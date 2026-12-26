# tln-pg

[![CI](https://github.com/opentalon/tln-pg/actions/workflows/ci.yml/badge.svg)](https://github.com/opentalon/tln-pg/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

**PostgreSQL store plugin for [tln](https://github.com/opentalon/tln-language).**

Facts live in an append-only log table in your Postgres, so every rule, `detect`, `enrich` and `was … ago` condition runs against a durable, tenant-scoped, time-travelling store. Your existing tables and views can be mapped in as read-only record sources, so rules read your data where it already lives. Select it the Active-Record way, in `mod.tln` + `config/store.tln`; no Go:

```tln
# mod.tln
plugin "pg" "v0.1.0" store
```
```tln
# config/store.tln  (absent → in-memory; env resolves at run time)
store pg {
  dsn         env "TLN_PG_DSN"   # postgres://user:pass@host:5432/db
  tenant_from "athlete_id"       # each run names its tenant in context.athlete_id
  migrate     "true"             # create tln.facts / tln.decisions if missing
}
```

This is a server setup: **one** store config and **one** connection pool serve every tenant. Your app supplies `athlete_id` with each run, as a run-context value (the same value a program can read as `context.athlete_id`). The store scopes every read and write of that run to that athlete: queries, `was … ago`, `enrich` freshness, writes, retracts, the decision log and erasure. The rule files stay tenant-free.

It **fails closed**: a run that carries no `athlete_id`, or an empty one, gets an error from the store. It never falls back to an empty or default tenant. The value must be a string or an integer (an integer `17` is the tenant `"17"`). Other types, floats included, are rejected rather than guessed at.

For a single-tenant deployment, fix the tenant in the config instead. `tln run` from the command line supplies no run context, so it needs one of these forms:

```tln
# config/store.tln — one tenant for the whole deployment
store pg {
  dsn     env "TLN_PG_DSN"
  tenant  "acme"               # every read and write is scoped to it
  migrate "true"
}
```
```tln
# config/store.tln — a per-process job (cron, worker) told its tenant by the environment
store pg {
  dsn    env "TLN_PG_DSN"
  tenant env "TLN_TENANT"
}
```

`tenant` and `tenant_from` are mutually exclusive: setting both is a config error at startup.
```tln
// rules.tln — detect/rules just use "the store"
define "heavy" {
  attr "km" > 20000
}

rule "Block heavy dispatch" {
  for records where type == "vehicle" and is "heavy"
  block "dispatch"
  reason "{attr.name} has {attr.km} km"
  priority HIGH
}

detect "Certification regressed" {
  for records where type == "machine" and status == "defective"
    and was (status == "certified") 90 days ago
  flag matching items
}
```
```bash
export TLN_PG_DSN=postgres://localhost:5432/app
tln bundle && tln run rules.tln     # with `tenant "acme"` (or `tenant env …`)
```

### Config keys

| key | default | meaning |
|---|---|---|
| `dsn` | (required) | libpq URL or `key=value` string; pool settings such as `pool_max_conns=8` go in it |
| `tenant` | `""` | one fixed tenant every query and write is scoped to |
| `tenant_from` | | run-context key each run's tenant is read from (e.g. `"athlete_id"`). The app supplies it per run; a run without it is refused. Excludes `tenant` |
| `schema` | `tln` | schema of the log tables |
| `table` | `facts` | facts log table |
| `decisions` | `decisions` | decision log table |
| `migrate` | `false` | `"true"` creates schema, tables and indexes (idempotent) |
| `view.<type>` | | map a table or view in as records of `<type>` (below) |
| `view.<type>.prefix` | `""` | attribute prefix for that source's columns |
| `view.<type>.offset` | `0` | added to the source's `id` to form the entity id |
| `view.<type>.shared` | `false` | `"true"` for a source with no `tenant` column that every tenant may read (e.g. reference data) |

## Your tables as record sources (read-only)

Prepare data with a plain Postgres view (or point at a table) and tln reads it without copying anything into the log:

```sql
CREATE VIEW public.tln_days AS
SELECT d.id,                  -- required: integer entity id
       d.athlete AS tenant,   -- matched against the run's tenant
       d.hrv, d.sleep_hours AS sleep, d.note,
       d.updated_at           -- optional: freshness + time-travel visibility
FROM daily_metrics d;
```
```tln
# config/store.tln
store pg {
  dsn         env "TLN_PG_DSN"
  tenant_from "athlete_id"
  migrate     "true"
  view.day    "public.tln_days"
}
```
```tln
define "under_recovered" {
  attr "hrv" < 45
}

rule "Rest day" {
  for records where type == "day" and is "under_recovered" and attr "sleep" < 6
  block "hard_training"
  reason "hrv {attr.hrv}, slept {attr.sleep}h"
}
```

The convention: each row is one record whose `type` is the configured name. Column `id` (smallint / integer / bigint) is the entity id, plus `view.<type>.offset`. Column `tenant` filters rows to the tenant of the run (from `tenant_from`) or the store (`tenant`). A source without one is rejected at startup, so a view that forgot its tenant column can't show one tenant's rows to another; reference data that every tenant may read (zones, exercise catalogues) is mapped with `view.<type>.shared "true"`, and a shared source must not have a `tenant` column. Column `updated_at`, if present, is the row's write time. Every other column is an attribute: `attr "<prefix><column>"`, stored as `:attr/<prefix><column>`. The view's columns are checked when the store opens. A missing relation, a missing or non-integer `id`, a missing `tenant` on a non-shared source, or a non-timestamp `updated_at` stops startup with an error that names the problem.

| Postgres column type | tln value |
|---|---|
| smallint, integer, bigint, real, double, numeric | number (float64) |
| text, varchar, char, uuid, citext, anything else | string (`::text`) |
| boolean | bool |
| date, timestamp, timestamptz | time (UTC) |
| arrays | list |
| json / jsonb | number / string / bool / list by JSON type; JSON `null` = unset |
| `NULL` | attribute unset: a predicate on it is false, `not` succeeds |

A pattern on a source attribute is translated into a predicate on that column (`v."hrv"::float8 > $1`), so the source's own indexes can be used. Only the columns a query names are read.

**Writes never touch a source.** tln has no write path to your tables. An assert or retract on a source-backed record lands in the log, which matches MemoryStore's one-value-per-cell rule:

- `Assert` of a source-backed attribute writes a log row that **shadows** the source value. The log value is what queries see, as if a later assert replaced an earlier one. Re-asserting an equal value is a refresh, as in MemoryStore.
- `Retract` of a source-backed attribute writes a tombstone that hides the source value. Retracting the whole record hides the record. Asserting into it again brings back only what you assert.
- Native facts can extend source records with attributes the source doesn't have, such as `enrich` results or corrections.

Entity ids are one shared space. Keep each source's ids, after its `offset`, disjoint from other sources and from the ids your program asserts natively (for example `view.day.offset "1000000000"`). Rows with duplicate `id`s within one source are not supported.

## Decision log

The engine's verdicts (`block` / `allow` / `requires`) and actions (`do …`) are data for the host, so a FactStore never sees them. The host records each run's result in `tln.decisions` (append-only, tenant-scoped; one transaction per run): run id, time, sequence, kind (`verdict` / `action`), rule, entity, verb, target, role, args, reason, priority, strict. Then "why did my plan change?" is a SQL question:

```sql
-- What did the rules decide for athlete-17's day 42, run by run?
SELECT logged_at, run_id, rule, verb, target, reason
FROM tln.decisions
WHERE tenant = 'athlete-17' AND entity = 42
ORDER BY logged_at, seq;

-- Which verdicts appeared or disappeared between the last two runs?
WITH runs AS (
  SELECT run_id, max(logged_at) AS at FROM tln.decisions
  WHERE tenant = 'athlete-17' GROUP BY run_id ORDER BY at DESC LIMIT 2),
v AS (
  SELECT d.run_id, d.entity, d.rule, d.verb, d.target FROM tln.decisions d
  JOIN runs USING (run_id) WHERE d.tenant = 'athlete-17' AND d.kind = 'verdict')
SELECT * FROM v v1 WHERE NOT EXISTS (
  SELECT 1 FROM v v2 WHERE v2.run_id <> v1.run_id AND (v2.entity, v2.rule, v2.verb, v2.target) = (v1.entity, v1.rule, v1.verb, v1.target));
```

Join it with the facts log on `(tenant, entity)` and `written_at` to see which writes came before a change.

## How facts are stored

`Migrate` (or `migrate "true"`) creates:

```sql
CREATE TABLE tln.facts (
  id           bigserial PRIMARY KEY,
  tenant       text        NOT NULL,
  entity       bigint      NOT NULL,   -- record id (tln record ids are integers)
  attr         text        NOT NULL,   -- ':record/type', ':attr/km', … ('' = bare entity)
  op           text        NOT NULL,   -- 'assert' | 'refresh' | 'retract'
  vkind        text        NOT NULL,   -- the Go type asserted: float64, int, string, bool, []any, time, …
  value        jsonb       NOT NULL,
  num          double precision,       -- shadow column: set for numbers
  str          text,                   -- shadow column: set for strings
  written_at   timestamptz NOT NULL,
  retracted_at timestamptz             -- set once, when superseded or retracted
);
-- one live state row per cell; partial indexes over live rows only
CREATE UNIQUE INDEX … ON tln.facts (tenant, entity, attr) WHERE op = 'assert' AND retracted_at IS NULL;
CREATE INDEX … ON tln.facts (tenant, attr, num)            WHERE op = 'assert' AND retracted_at IS NULL AND num IS NOT NULL;
CREATE INDEX … ON tln.facts (tenant, attr, left(str, 256)) WHERE op = 'assert' AND retracted_at IS NULL AND str IS NOT NULL;
CREATE INDEX … ON tln.facts (tenant, entity, attr, written_at);
```

The table is a **write log**. Rows are never deleted, and every write adds a row:

- **Assert** of a new value adds an `assert` row and stamps `retracted_at` on the row it replaces. This is the only in-place update, and it turns each state row into a validity interval `[written_at, retracted_at)`.
- **Assert** of an equal value (numerically equal counts) adds a `refresh` row. The stored value and its Go type stay as they were, as in MemoryStore.
- **Retract** adds one `retract` row per removed cell, recording the removed value, and closes the state row.

A batch of facts is one transaction. Writers to the same entity serialize on a transaction advisory lock.

## Queries: pushdown vs fallback

MemoryStore's semantics are the spec. `Query` evaluates its clauses against one entity at a time: left to right, first-match bindings, no backtracking, and one value per attribute. That makes the common shapes translate to a single SQL statement: one join per attribute, and a boolean condition per entity.

**Pushed down to SQL:**

- **Patterns.** Literal, variable and wildcard values; repeated variables unify.
- **Predicates.** `<` `<=` `>` `>=` `==` `!=` `starts_with` `ends_with` `contains`, and `in` / `not_in` against a literal list. They compare on the typed shadow columns with MemoryStore's rules: numbers compare across int and float, NaN compares false, there is no cross-type ordering, string tests scan lists element by element, and a nil or unbound side is false.
- **`not`.** Becomes `NOT (…)`.
- **`or`.** Bindings come from the first branch that matches, as `CASE`.
- **Aggregates.** `count` `sum`/`total` `avg` `min` `max`, with or without `GroupBy`. Sums are ordered by entity so float rounding matches MemoryStore exactly. Groups are merged by MemoryStore's `%v` group key, in its order.
- **Source views.** Patterns read the view's columns directly.

**Rolled up client-side.** SQL still does the filtering, but Go does the arithmetic, when an exact SQL roll-up isn't possible:

- two SQL groups render to the same `%v` key (`5` and `"5"`)
- NaN or -0 reaches `min`/`max`, where MemoryStore's result depends on row order
- a float8 sum overflows (Postgres errors where Go yields ±Inf)

**Fallback to MemoryStore**, which is exact by construction: rule calls (`RuleCall`, recursive `Rules`, well-founded `Negation`), `FullText`, and `in` / `not_in` against a variable. The store loads the tenant's visible facts for just the attributes the query (and its rule bodies) names, plus every entity id, into a fresh MemoryStore and asks it. A full-text clause with no attribute loads all attributes. For an as-of query with rules, the store rebuilds both the snapshot and current state, because MemoryStore resolves rules against current state.

Each path is counted, so tests and operators can see which one ran.

## Freshness, time travel, tenants, erasure

- **Freshness** (`enrich … stale_after`). The last-written time of a cell is its latest `assert` or `refresh` since its last retraction, so re-asserting an unchanged value refreshes it. A source cell's last-written time is the row's `updated_at` (or a later logged refresh). A cell that is not set has no write time.
- **Time travel** (`was ( … ) N ago`). The same translated query runs over state rows with `written_at <= t AND (retracted_at IS NULL OR retracted_at > t)`. Source rows count as visible at `t` when `updated_at <= t`, and always when the view has no `updated_at`. Sources have no history, so their *current* values are used. Bare entities (declared with no attributes) don't exist in the past, as in MemoryStore.
- **Tenants.** Every statement filters on the tenant: the one the run names (`tenant_from`) or the configured one (`tenant`). With `tenant_from`, freshness is answered for the run's tenant too. A host asking for a write time without a run can only get "unknown", which makes `enrich` refresh rather than read another tenant's times. A per-athlete or per-customer tenant makes everything learned from the data, such as `learned_threshold` percentiles and `calculate` averages, personal to that tenant. For defence in depth you can add Postgres row-level security on `tln.facts` / `tln.decisions` keyed on a session setting, and give each tenant's role its own DSN.
- **GDPR erasure.** Hard-deleting a tenant is the only operation that deletes from the logs. It removes the tenant's facts and decision rows in one transaction and never touches source tables. The host can call the store's purge, or run it in SQL:

  ```sql
  BEGIN;
  DELETE FROM tln.facts     WHERE tenant = 'athlete-17';
  DELETE FROM tln.decisions WHERE tenant = 'athlete-17';
  COMMIT;
  ```

## Where pg can differ from MemoryStore

Every case below is deliberate, and the tests either cover it or skip it:

| case | MemoryStore | tln-pg |
|---|---|---|
| comparing two lists / maps with `==`, re-asserting a list onto a list | panics (Go `==` on slices) | compares deeply (the conformance test skips such cases and counts them) |
| non-integer record id in a batch | applies the facts before it, then errors | errors, applies nothing (one transaction) |
| record id beyond int64 | wraps silently | rejected |
| strings containing NUL (`\x00`) or invalid UTF-8 | stored | rejected by Postgres |
| `time.Time` values | returned with their original location; `==` compares location too | returned in UTC; equality compares the instant |
| maps, structs, int8/uint… values | stored as-is | stored as JSON, returned as `map[string]any` / float64 |
| writes stamped by a clock that goes backwards | history picks the latest stamp ≤ t | a backwards interval is never visible |
| timestamps | nanoseconds | microseconds (Postgres' resolution; the store truncates) |
| source views | n/a | current column values are used for past instants |

NaN, ±Inf and -0 are stored exactly: the `num` column keeps the IEEE value, and `value` stores them as JSON strings. SQL comparisons guard NaN so that it never compares, as in Go.

## Running the tests

The integration tests run against a real Postgres. Set `TLN_PG_TEST_DSN` (they skip with a message when it is unset); each test creates and drops its own schema. `scripts/test-pg.sh` does all of that against a throwaway cluster:

```bash
scripts/test-pg.sh                       # newest local PostgreSQL (Homebrew @18/@17, /usr/lib/postgresql)
PG_VERSION=17 scripts/test-pg.sh         # a specific version
PG_VERSION=18 scripts/test-pg.sh -run TestConformance -v
TLN_PG_SEED=7 TLN_PG_WORLDS=1000 TLN_PG_VIEW_WORLDS=200 scripts/test-pg.sh -run 'TestConformance|TestViewConformance'
```

It prefers a local `pg_ctl` (or `PG_BIN`), falls back to `docker run postgres:<version>`, runs `go test -race ./...`, and tears the cluster down.

- **Differential conformance.** Seeded random fact histories (asserts, refreshes, all three retract forms, every value type including NaN, -0, lists and nil) and random queries (patterns, every predicate op over mixed and missing values, nested `not` / `or`, aggregates and group-by, rule calls, full text) run on MemoryStore and on Postgres, current and as-of. The results must match exactly: same rows, same order, same Go types. Freshness is compared for every cell. The default run is about 7,000 queries; a failure is shrunk and printed with its facts, the generated SQL and the log rows.
- **Source views.** The same comparison runs over a customer table behind a view, with shadowing writes, tombstones, NULLs, tenant filtering and `updated_at` freshness. A check confirms the source is never written.
- **End-to-end.** Real programs run through the engine on Postgres and on MemoryStore and must give identical results: rules with verdicts and actions, `define` / `is`, arithmetic, `detect`, `calculate`, `learned_threshold`, `was … ago`, `enrich` staleness with a fake tool, retracts, tenant isolation, a rule over a view, and the decision log round trip.
- **Tenant from the run.** Two athletes run through one `tenant_from` store and pool, each with its own run context. The tests check isolation both ways for reads, writes and retracts, view rows filtered by the `tenant` column, per-tenant `enrich` staleness, per-tenant decision log and erasure, and refusal of every operation when the run has no tenant, an empty one or an unusable one. They also check that `tenant` together with `tenant_from` is a config error.
- **Unit tests** cover SQL generation, value codecs and config parsing, and need no database.

CI (`.github/workflows/ci.yml`) runs unit tests without a database; the full suite against `postgres:15`, `16`, `17` and `18` service containers; golangci-lint (pinned); and a gofmt check.

## Registration

No change to tln-language is needed. `plugin "pg" "<version>" store` resolves to `github.com/opentalon/tln-pg` by the manifest's naming convention. `tln bundle` calls this package's `Factory` with the `config/store.tln` block. The bundle's minimum tln version is raised to the one this module requires. The bundle never closes the store; the connection pool goes away with the process.

## Limits and roadmap

- **Reactive (`LISTEN/NOTIFY`).** The store does not emit FactStore events yet. A trigger on `tln.facts` that `NOTIFY`s per write would let `on assert` / `on retract` blocks fire across processes.
- **pgvector.** `find similar` / vector search is not wired. A `vector` column with an HNSW index is the natural fit.
- **TimescaleDB.** The log is time-ordered and append-mostly, so it suits a hypertable on `written_at`, with compression for old intervals.
- **Pushdown coverage.** Rule calls and full text use the exact MemoryStore fallback. Non-recursive rules could become CTEs, recursive ones `WITH RECURSIVE`, and full text `tsvector`.
- **Scale.** Pushdown queries scale with Postgres. Fallback queries load the referenced attributes of the whole tenant, which is fine for per-tenant volumes in the tens of thousands of facts.
- **Pull** specs are ignored, as in MemoryStore.

## Where it fits

`tln-pg` is a **store** plugin (a `FactStore`) selected via `config/store.tln`, alongside [tln-db](https://github.com/opentalon/tln-db) and [tln-datalevin](https://github.com/opentalon/tln-datalevin). Core ships only the in-memory store; every other backend is a plugin. Design: [ADR 0013](https://github.com/opentalon/tln-language/blob/master/docs/design/0013-mod-tln-plugin-loading.md).

## License

Apache 2.0 — see [LICENSE](LICENSE).

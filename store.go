// Package tlnpg is a PostgreSQL FactStore backend for the tln rule language.
//
// Facts live in an append-only log table (default tln.facts): every Assert,
// refresh and Retract is a row, so the full write history is queryable and
// time-travel (`was … ago`) and freshness (`stale_after`) come from the same
// table. Customer tables and views can be mapped in as read-only record
// sources. Queries are translated to SQL where the translation is exact and
// otherwise evaluated by tln's reference MemoryStore over the relevant facts.
//
// Projects select it from config/store.tln (see README); hosts embedding tln
// can construct it with [New].
package tlnpg

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/opentalon/tln-language/pkg/factstore"
)

// Store is a tenant-scoped FactStore over PostgreSQL. It implements
// factstore.FactStore, factstore.Freshness and factstore.TimeTraveler.
// A Store is safe for concurrent use.
type Store struct {
	sh     *shared
	tenant string
}

// shared is the state every tenant-scoped copy of a Store shares.
type shared struct {
	pool      *pgxpool.Pool
	ownsPool  bool
	closeOnce sync.Once

	schema    string
	table     string
	decisions string

	clock func() time.Time
	views []*viewSource

	// freshnessTimeout bounds LastWritten, whose interface has no context.
	freshnessTimeout time.Duration

	stats Stats
}

// Stats counts which evaluation path answered queries. Read with
// [Store.Stats]; useful to assert in tests that a query was pushed down.
type Stats struct {
	// Pushdown counts queries answered by a single translated SQL statement.
	Pushdown atomic.Uint64
	// ClientAggregate counts aggregate queries whose filtering ran in SQL but
	// whose roll-up ran in Go (group keys that collide under MemoryStore's
	// %v grouping, NaN under min/max, or float overflow in SQL).
	ClientAggregate atomic.Uint64
	// Fallback counts queries evaluated by an in-process MemoryStore loaded
	// with the facts the query references (rules, full-text, …).
	Fallback atomic.Uint64
}

// StatsSnapshot is a point-in-time copy of [Stats].
type StatsSnapshot struct {
	Pushdown, ClientAggregate, Fallback uint64
}

// Stats returns the evaluation-path counters (shared by tenant copies).
func (s *Store) Stats() StatsSnapshot {
	return StatsSnapshot{
		Pushdown:        s.sh.stats.Pushdown.Load(),
		ClientAggregate: s.sh.stats.ClientAggregate.Load(),
		Fallback:        s.sh.stats.Fallback.Load(),
	}
}

// Option configures [New] / [NewFromPool].
type Option func(*config)

type config struct {
	tenant    string
	schema    string
	table     string
	decisions string
	migrate   bool
	clock     func() time.Time
	views     []View
}

// WithTenantID sets the tenant every query and write is scoped to (default "").
func WithTenantID(id string) Option { return func(c *config) { c.tenant = id } }

// WithTable sets the schema and name of the facts log table
// (default "tln", "facts").
func WithTable(schema, table string) Option {
	return func(c *config) {
		if schema != "" {
			c.schema = schema
		}
		if table != "" {
			c.table = table
		}
	}
}

// WithDecisionsTable sets the name of the decision-log table, in the same
// schema as the facts table (default "decisions").
func WithDecisionsTable(name string) Option {
	return func(c *config) {
		if name != "" {
			c.decisions = name
		}
	}
}

// WithMigrate runs [Store.Migrate] when the store is opened.
func WithMigrate(on bool) Option { return func(c *config) { c.migrate = on } }

// WithClock overrides the clock that stamps writes (default time.Now).
// Timestamps are truncated to microseconds, Postgres' resolution.
func WithClock(fn func() time.Time) Option { return func(c *config) { c.clock = fn } }

// WithView maps a read-only table or view in as a record source.
func WithView(v View) Option { return func(c *config) { c.views = append(c.views, v) } }

// New connects to dsn (a libpq URL or key=value string; pgxpool settings
// such as pool_max_conns are accepted) and returns a Store.
func New(ctx context.Context, dsn string, opts ...Option) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("tln-pg: connect: %w", err)
	}
	s, err := newStore(ctx, pool, true, opts)
	if err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

// NewFromPool wraps an existing pool. Close does not close a pool the
// caller passed in.
func NewFromPool(ctx context.Context, pool *pgxpool.Pool, opts ...Option) (*Store, error) {
	return newStore(ctx, pool, false, opts)
}

func newStore(ctx context.Context, pool *pgxpool.Pool, owns bool, opts []Option) (*Store, error) {
	cfg := config{schema: "tln", table: "facts", decisions: "decisions"}
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.clock == nil {
		cfg.clock = time.Now
	}
	sh := &shared{
		pool: pool, ownsPool: owns,
		schema: cfg.schema, table: cfg.table, decisions: cfg.decisions,
		clock:            cfg.clock,
		freshnessTimeout: 5 * time.Second,
	}
	s := &Store{sh: sh, tenant: cfg.tenant}
	if cfg.migrate {
		if err := s.Migrate(ctx); err != nil {
			return nil, err
		}
	}
	for _, v := range cfg.views {
		vs, err := s.loadView(ctx, v)
		if err != nil {
			return nil, err
		}
		sh.views = append(sh.views, vs)
	}
	if err := checkViewTypes(sh.views); err != nil {
		return nil, err
	}
	return s, nil
}

// WithTenant returns a copy of the store scoped to tenant id. The copy shares
// the pool, views and counters; close only the original.
func (s *Store) WithTenant(id string) *Store {
	return &Store{sh: s.sh, tenant: id}
}

// Tenant reports the tenant this store is scoped to.
func (s *Store) Tenant() string { return s.tenant }

// Pool exposes the underlying pool (for hosts that share it).
func (s *Store) Pool() *pgxpool.Pool { return s.sh.pool }

// Close releases the pool when the store opened it. Safe to call twice.
func (s *Store) Close() {
	s.sh.closeOnce.Do(func() {
		if s.sh.ownsPool {
			s.sh.pool.Close()
		}
	})
}

func (s *Store) now() time.Time {
	return s.sh.clock().Truncate(time.Microsecond)
}

// factsTable is the quoted, schema-qualified facts table name.
func (sh *shared) factsTable() string {
	return pgx.Identifier{sh.schema, sh.table}.Sanitize()
}

func (sh *shared) decisionsTable() string {
	return pgx.Identifier{sh.schema, sh.decisions}.Sanitize()
}

// indexName derives an index identifier from the table name, kept under
// Postgres' 63-byte limit.
func indexName(table, suffix string) string {
	n := table + "_" + suffix
	if len(n) > 63 {
		n = n[:63]
	}
	return pgx.Identifier{n}.Sanitize()
}

// Migrate creates the schema, the facts log table, the decision-log table
// and their indexes. Idempotent; concurrent callers serialize on an advisory
// lock.
func (s *Store) Migrate(ctx context.Context) error {
	sh := s.sh
	t := sh.factsTable()
	d := sh.decisionsTable()
	stmts := []string{
		fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS %s`, pgx.Identifier{sh.schema}.Sanitize()),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
  id           bigserial PRIMARY KEY,
  tenant       text        NOT NULL,
  entity       bigint      NOT NULL,
  attr         text        NOT NULL,
  op           text        NOT NULL CHECK (op IN ('assert','refresh','retract')),
  vkind        text        NOT NULL,
  value        jsonb       NOT NULL,
  num          double precision,
  str          text,
  written_at   timestamptz NOT NULL,
  retracted_at timestamptz
)`, t),
		// At most one live state row per cell: this is what makes Assert
		// replacing (MemoryStore holds one value per entity+attribute).
		fmt.Sprintf(`CREATE UNIQUE INDEX IF NOT EXISTS %s ON %s (tenant, entity, attr) WHERE op = 'assert' AND retracted_at IS NULL`,
			indexName(sh.table, "live_cell"), t),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (tenant, attr, num) WHERE op = 'assert' AND retracted_at IS NULL AND num IS NOT NULL`,
			indexName(sh.table, "live_num"), t),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (tenant, attr, left(str, 256)) WHERE op = 'assert' AND retracted_at IS NULL AND str IS NOT NULL`,
			indexName(sh.table, "live_str"), t),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (tenant, entity, attr, written_at)`,
			indexName(sh.table, "history"), t),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
  id         bigserial PRIMARY KEY,
  run_id     text        NOT NULL,
  tenant     text        NOT NULL,
  logged_at  timestamptz NOT NULL,
  seq        integer     NOT NULL,
  kind       text        NOT NULL CHECK (kind IN ('verdict','action')),
  rule       text        NOT NULL,
  entity     bigint      NOT NULL,
  verb       text        NOT NULL,
  target     text,
  role       text,
  args       jsonb,
  reason     text,
  priority   text,
  strict     boolean
)`, d),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (tenant, run_id, seq)`, indexName(sh.decisions, "run"), d),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (tenant, entity, logged_at)`, indexName(sh.decisions, "entity"), d),
	}
	tx, err := sh.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("tln-pg: migrate: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "tln-pg-migrate:"+t); err != nil {
		return fmt.Errorf("tln-pg: migrate: %w", err)
	}
	for _, q := range stmts {
		if _, err := tx.Exec(ctx, q); err != nil {
			return fmt.Errorf("tln-pg: migrate: %w\n%s", err, firstLine(q))
		}
	}
	return tx.Commit(ctx)
}

// PurgeTenant hard-deletes every fact and decision-log row of this store's
// tenant — the GDPR erasure path, and the only operation that deletes from
// the logs. Source views are never touched. Returns the facts rows deleted.
func (s *Store) PurgeTenant(ctx context.Context) (int64, error) {
	tx, err := s.sh.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	tag, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE tenant = $1`, s.sh.factsTable()), s.tenant)
	if err != nil {
		return 0, fmt.Errorf("tln-pg: purge: %w", err)
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE tenant = $1`, s.sh.decisionsTable()), s.tenant); err != nil {
		return 0, fmt.Errorf("tln-pg: purge decisions: %w", err)
	}
	return tag.RowsAffected(), tx.Commit(ctx)
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

var (
	_ factstore.FactStore    = (*Store)(nil)
	_ factstore.Freshness    = (*Store)(nil)
	_ factstore.TimeTraveler = (*Store)(nil)
)

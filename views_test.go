package tlnpg

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/opentalon/tln-language/pkg/factstore"
)

// viewAttrs are the attributes the daily_metrics view exposes as type "day".
var viewAttrs = []string{":record/type", ":attr/hrv", ":attr/sleep", ":attr/note", ":attr/ok", ":attr/tags", ":attr/extra", ":attr/a"}

type metricRow struct {
	id     int
	tenant string
	hrv    any // float64 or nil
	sleep  any // float64 (numeric column) or nil
	note   any // string or nil
	ok     any // bool or nil
	tags   any // []any of strings or nil
	extra  any // JSON scalar/array or nil (SQL NULL); jsonNull = JSON null
}

var jsonNull = struct{}{}

// setupMetrics creates a customer table and a view over it in schema.
func setupMetrics(t *testing.T, schema string, rows []metricRow) {
	t.Helper()
	tbl := schema + ".daily_metrics"
	exec(t, `CREATE TABLE `+tbl+` (id integer PRIMARY KEY, tenant text NOT NULL, hrv double precision, sleep numeric, note text, ok boolean, tags text[], extra jsonb, internal_secret text, updated_at timestamptz NOT NULL)`)
	exec(t, `CREATE VIEW `+schema+`.tln_days AS SELECT id, tenant, hrv, sleep, note, ok, tags, extra, updated_at FROM `+tbl)
	for _, r := range rows {
		var extra any
		switch e := r.extra.(type) {
		case nil:
		case struct{}:
			extra = "null"
		default:
			b, _ := encodeList([]any{e})
			s := string(b)
			extra = s[1 : len(s)-1]
		}
		var tags any
		if l, ok := r.tags.([]any); ok {
			ss := make([]string, len(l))
			for i, x := range l {
				ss[i] = x.(string)
			}
			tags = ss
		}
		exec(t, `INSERT INTO `+tbl+` VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, 'do-not-read', $9)`,
			r.id, r.tenant, r.hrv, r.sleep, r.note, r.ok, tags, extra, viewT0)
	}
}

var viewT0 = time.Date(2025, 12, 1, 0, 0, 0, 0, time.UTC)

// memFacts is what MemoryStore holds for the same rows (offset applied).
func memFacts(rows []metricRow, tenant string, offset int) []factstore.Fact {
	var out []factstore.Fact
	for _, r := range rows {
		if r.tenant != tenant {
			continue
		}
		id := strconv.Itoa(r.id + offset)
		out = append(out, factstore.Fact{RecordID: id, Attribute: ":record/type", Value: "day"})
		add := func(attr string, v any) {
			if v == nil || v == jsonNull {
				return
			}
			out = append(out, factstore.Fact{RecordID: id, Attribute: attr, Value: v})
		}
		add(":attr/hrv", r.hrv)
		add(":attr/sleep", r.sleep)
		add(":attr/note", r.note)
		add(":attr/ok", r.ok)
		add(":attr/tags", r.tags)
		add(":attr/extra", r.extra)
	}
	return out
}

func randomMetric(g *gen, id int) metricRow {
	r := metricRow{id: id, tenant: []string{"acme", "acme", "other"}[g.pick(3)]}
	maybe := func(v any) any {
		if g.chance(0.2) {
			return nil
		}
		return v
	}
	r.hrv = maybe([]float64{40, 55.5, 60, 0.1, 72, 0}[g.pick(6)])
	r.sleep = maybe([]float64{6.5, 7, 8.25, 0.3}[g.pick(4)])
	r.note = maybe(genStrings[g.pick(len(genStrings))])
	r.ok = maybe(g.chance(0.5))
	n := g.pick(3)
	tags := make([]any, n)
	for i := range tags {
		tags[i] = genStrings[1+g.pick(len(genStrings)-1)]
	}
	r.tags = maybe(tags)
	switch g.pick(6) {
	case 0:
		r.extra = nil
	case 1:
		r.extra = jsonNull
	case 2:
		r.extra = 3.0
	case 3:
		r.extra = "abc"
	case 4:
		r.extra = true
	default:
		r.extra = []any{"a", 1.0}
	}
	return r
}

func TestViewConformance(t *testing.T) {
	testDSN(t)
	seed := int64(envInt("TLN_PG_SEED", 20261226))
	worlds := envInt("TLN_PG_VIEW_WORLDS", 25)
	total := 0
	for w := 0; w < worlds; w++ {
		ws := seed + int64(w)
		t.Run(fmt.Sprintf("world-%d", ws), func(t *testing.T) {
			total += runViewWorld(t, ws)
		})
		if t.Failed() {
			break
		}
	}
	t.Logf("view conformance: %d worlds, %d queries", worlds, total)
}

func runViewWorld(t *testing.T, seed int64) int {
	const offset = 1000
	g := &gen{r: rand.New(rand.NewSource(seed)), attrs: viewAttrs}
	schema := testSchema(t)
	var rows []metricRow
	for id := 1; id <= 6; id++ {
		rows = append(rows, randomMetric(g, id))
	}
	setupMetrics(t, schema, rows)

	clock := newClock()
	clock.Set(viewT0)
	pg, err := New(context.Background(), testDSN(t), WithTable(schema, "facts"), WithMigrate(true), WithClock(clock.Now),
		WithTenantID("acme"), WithView(View{Type: "day", Relation: schema + ".tln_days", IDOffset: offset}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(pg.Close)
	mem := factstore.NewMemoryStore()
	mem.SetClock(clock.Now)
	mustAssert(t, mem, memFacts(rows, "acme", offset)...)
	b := &both{t: t, pg: pg, mem: mem, clock: clock}

	entities := []int{1, 2, 3, 1001, 1002, 1003, 1004, 1005, 1006}
	var stepTimes []time.Time
	n := 0
	for step := 0; step < 14; step++ {
		clock.Advance(time.Minute)
		stepTimes = append(stepTimes, clock.Now())
		snap := mem.Snapshot()
		id := entities[g.pick(len(entities))]
		// Writes to a view entity of another tenant would create a native
		// entity there; keep writes on visible view rows and native ids.
		if id > offset && rows[id-offset-1].tenant != "acme" {
			id -= offset
		}
		attr := viewAttrs[g.pick(len(viewAttrs))]
		switch x := g.r.Float64(); {
		case x < 0.55:
			v := g.value()
			if prev, ok := snap[id][attr]; ok && sameSliceType(prev, v) {
				continue
			}
			if g.chance(0.3) {
				if prev, ok := snap[id][attr]; ok && !isSlice(prev) {
					v = prev // refresh
				}
			}
			b.assert(factstore.Fact{RecordID: strconv.Itoa(id), Attribute: attr, Value: v})
		case x < 0.85:
			p := factstore.RetractPattern{RecordID: strconv.Itoa(id), Attribute: attr}
			if cur, ok := snap[id][attr]; ok && g.chance(0.5) && !isSlice(cur) {
				p.Value = cur
			}
			b.retract(p)
		case x < 0.93:
			b.retract(factstore.RetractPattern{RecordID: strconv.Itoa(id)})
		default:
			b.assert(factstore.Fact{RecordID: strconv.Itoa(id)})
		}
		for i := 0; i < 25; i++ {
			q := g.query()
			var asOf *time.Time
			if g.chance(0.3) {
				at := stepTimes[g.pick(len(stepTimes))]
				if g.chance(0.2) {
					at = viewT0.Add(-time.Second) // before the view rows existed
				}
				asOf = &at
			}
			want, ok := memQuery(mem, q, asOf)
			if !ok {
				continue
			}
			got, err := pgQuery(pg, q, asOf)
			if err != nil || !sameRows(got, want) {
				reportMismatch(t, b, q, asOf)
				return n
			}
			n++
		}
	}
	for _, id := range append(entities, 4, 1007) {
		for _, attr := range viewAttrs {
			rid := strconv.Itoa(id)
			wt, wok := mem.LastWritten(rid, attr)
			gt, gok := pg.LastWritten(rid, attr)
			if wok != gok || !wt.Equal(gt) {
				t.Fatalf("LastWritten(%s, %s): pg %v %v, mem %v %v", rid, attr, gt, gok, wt, wok)
			}
		}
	}
	// The source is never written.
	var cnt int
	if err := admin(t).QueryRow(context.Background(), `SELECT count(*) FROM `+schema+`.daily_metrics WHERE internal_secret <> 'do-not-read'`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("source table modified: %d %v", cnt, err)
	}
	return n
}

func TestViewValidation(t *testing.T) {
	schema := testSchema(t)
	exec(t, `CREATE TABLE `+schema+`.noid (key int, v text)`)
	exec(t, `CREATE TABLE `+schema+`.badid (id text, v text)`)
	exec(t, `CREATE TABLE `+schema+`.notenant (id int, v text)`)
	exec(t, `CREATE TABLE `+schema+`.withtenant (id int, tenant text, v text)`)
	dsn := testDSN(t)
	for _, tc := range []struct {
		rel    string
		shared bool
		want   string
	}{
		{schema + ".missing", true, "not found"},
		{schema + ".noid", true, "no `id` column"},
		{schema + ".badid", true, "column id must be"},
		{schema + ".notenant", false, "no `tenant` column"},
		{schema + ".withtenant", true, "marked shared but has a `tenant` column"},
	} {
		_, err := New(context.Background(), dsn, WithTable(schema, "facts"), WithMigrate(true), WithView(View{Type: "x", Relation: tc.rel, Shared: tc.shared}))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("view %s: err = %v, want %q", tc.rel, err, tc.want)
		}
	}
}

// A source with no tenant column is visible to every tenant only when it is
// marked shared.
func TestSharedViewVisibleToEveryTenant(t *testing.T) {
	schema := testSchema(t)
	exec(t, `CREATE TABLE `+schema+`.zones (id int, name text)`)
	exec(t, `INSERT INTO `+schema+`.zones VALUES (1, 'alps')`)
	for _, tenant := range []string{"a", "b"} {
		s, err := New(context.Background(), testDSN(t), WithTable(schema, "facts"), WithMigrate(true), WithTenantID(tenant),
			WithView(View{Type: "zone", Relation: schema + ".zones", Shared: true}))
		if err != nil {
			t.Fatal(err)
		}
		rows, err := s.Query(context.Background(), factstore.Query{
			Find:  []string{"?e", "?n"},
			Where: []factstore.Clause{&factstore.Pattern{Entity: factstore.Var("?e"), Attribute: ":attr/name", Value: factstore.Var("?n")}},
		})
		s.Close()
		if err != nil || len(rows) != 1 || rows[0][1] != "alps" {
			t.Fatalf("tenant %s: rows %v err %v", tenant, rows, err)
		}
	}
}

func TestViewPushdownUsesColumns(t *testing.T) {
	schema := testSchema(t)
	setupMetrics(t, schema, []metricRow{{id: 1, tenant: "acme", hrv: 50.0, note: "x"}, {id: 2, tenant: "acme", hrv: 70.0}})
	s, err := New(context.Background(), testDSN(t), WithTable(schema, "facts"), WithMigrate(true), WithTenantID("acme"),
		WithView(View{Type: "day", Relation: schema + ".tln_days", Prefix: "day."}))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := factstore.Query{Find: []string{"?e", "?h"}, Where: []factstore.Clause{pat(":record/type", L("day")), pat(":attr/day.hrv", V("h")), pred(">", V("h"), L(60))}}
	got := mustQuery(t, s, q)
	if !sameRows(got, [][]any{{2.0, 70.0}}) {
		t.Fatalf("got %v", got)
	}
	if st := s.Stats(); st.Pushdown != 1 || st.Fallback != 0 {
		t.Fatalf("stats %+v", st)
	}
	pl, err := translate(s.sh, s.tenant, q, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(pl.sql, `v."hrv"::float8`) || strings.Contains(pl.sql, "internal_secret") {
		t.Fatalf("SQL should read the hrv column directly:\n%s", pl.sql)
	}
}

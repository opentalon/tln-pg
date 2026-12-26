package tlnpg

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/opentalon/tln-language/pkg/factstore"
	"github.com/opentalon/tln-language/pkg/tln"
)

// both builds a pg store and a MemoryStore on one shared clock and applies
// the same writes to both.
type both struct {
	t     *testing.T
	pg    *Store
	mem   *factstore.MemoryStore
	clock *testClock
}

func newBoth(t *testing.T, opts ...Option) *both {
	t.Helper()
	clock := newClock()
	pg, _ := newTestStore(t, append([]Option{WithClock(clock.Now)}, opts...)...)
	mem := factstore.NewMemoryStore()
	mem.SetClock(clock.Now)
	return &both{t: t, pg: pg, mem: mem, clock: clock}
}

func (b *both) assert(facts ...factstore.Fact) {
	b.t.Helper()
	mustAssert(b.t, b.pg, facts...)
	mustAssert(b.t, b.mem, facts...)
}

func (b *both) retract(p factstore.RetractPattern) {
	b.t.Helper()
	if err := b.pg.Retract(context.Background(), p); err != nil {
		b.t.Fatalf("pg Retract: %v", err)
	}
	if err := b.mem.Retract(context.Background(), p); err != nil {
		b.t.Fatalf("mem Retract: %v", err)
	}
}

// check runs q on both and fails on any difference.
func (b *both) check(q factstore.Query) [][]any {
	b.t.Helper()
	return b.checkAsOf(q, nil)
}

func (b *both) checkAsOf(q factstore.Query, asOf *time.Time) [][]any {
	b.t.Helper()
	want, ok := memQuery(b.mem, q, asOf)
	if !ok {
		b.t.Fatalf("MemoryStore failed on %s", q.String())
	}
	var got [][]any
	var err error
	if asOf != nil {
		got, err = b.pg.QueryAsOf(context.Background(), q, *asOf)
	} else {
		got, err = b.pg.Query(context.Background(), q)
	}
	if err != nil {
		b.t.Fatalf("pg query %s: %v", q.String(), err)
	}
	if !sameRows(got, want) {
		b.t.Fatalf("query %s\n pg:\n%s mem:\n%s", q.String(), fmtRows(got), fmtRows(want))
	}
	return got
}

func TestBasicPatternsAndTypes(t *testing.T) {
	b := newBoth(t)
	b.assert(
		f(1, ":record/type", "vehicle"), f(1, ":attr/km", 25000.0), f(1, ":attr/name", "Truck"),
		f(2, ":record/type", "vehicle"), f(2, ":attr/km", 12000), f(2, ":attr/active", true),
		f(3, ":record/type", "depot"), f(3, ":attr/tags", []any{"north", "cold", 3.0}),
		f(4, ":attr/n64", int64(1<<60)), f(4, ":attr/nil", nil), f(4, ":attr/f32", float32(1.5)),
		f(5, ":attr/nan", math.NaN()), f(5, ":attr/inf", math.Inf(-1)), f(5, ":attr/negz", math.Copysign(0, -1)),
		f(6, ":attr/strs", []string{"a", "b"}), f(6, ":attr/when", time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)),
		f(7, "", nil),
	)
	b.check(factstore.Query{Find: []string{"?e"}})
	b.check(factstore.Query{Find: []string{"?e", "?km"}, Where: []factstore.Clause{pat(":record/type", L("vehicle")), pat(":attr/km", V("km"))}})
	b.check(factstore.Query{Find: []string{"?e"}, Where: []factstore.Clause{pat(":attr/km", V("km")), pred(">", V("km"), L(20000))}})
	b.check(factstore.Query{Find: []string{"?e", "?v"}, Where: []factstore.Clause{pat(":attr/n64", V("v"))}})
	b.check(factstore.Query{Find: []string{"?e", "?v"}, Where: []factstore.Clause{pat(":attr/nil", V("v"))}})
	b.check(factstore.Query{Find: []string{"?e", "?v", "?w", "?x"}, Where: []factstore.Clause{pat(":attr/nan", V("v")), pat(":attr/inf", V("w")), pat(":attr/negz", V("x"))}})
	b.check(factstore.Query{Find: []string{"?e", "?v", "?w", "?x"}, Where: []factstore.Clause{pat(":attr/strs", V("v")), pat(":attr/when", V("w")), &factstore.Not{Body: []factstore.Clause{pat(":attr/zzz", V("x"))}}}})
	b.check(factstore.Query{Find: []string{"?e", "?t"}, Where: []factstore.Clause{pat(":attr/tags", V("t")), pred("contains", V("t"), L("ol"))}})
	b.check(factstore.Query{Find: []string{"?e"}, Where: []factstore.Clause{&factstore.Not{Body: []factstore.Clause{pat(":record/type", L("vehicle"))}}}})
	b.check(factstore.Query{Find: []string{"?e", "?x"}, Where: []factstore.Clause{&factstore.Or{Branches: [][]factstore.Clause{
		{pat(":attr/km", V("x")), pred(">", V("x"), L(20000))},
		{pat(":attr/name", V("x"))},
		{pat(":attr/active", V("x"))},
	}}}})
	if st := b.pg.Stats(); st.Fallback != 0 || st.Pushdown == 0 {
		t.Fatalf("stats = %+v, want all pushed down", st)
	}
}

func TestAssertReplaceRefreshRetract(t *testing.T) {
	b := newBoth(t)
	b.assert(f(1, ":attr/x", 5), f(1, ":attr/y", "a"))
	b.clock.Advance(time.Second)
	b.assert(f(1, ":attr/x", 5.0)) // numerically equal: refresh, keeps int
	t1 := b.clock.Now()
	b.clock.Advance(time.Second)
	b.assert(f(1, ":attr/x", 6.0))
	q := factstore.Query{Find: []string{"?e", "?x", "?y"}, Where: []factstore.Clause{pat(":attr/x", V("x")), pat(":attr/y", V("y"))}}
	b.check(q)
	b.checkAsOf(q, &t1)
	if got, ok := b.pg.LastWritten("1", ":attr/x"); !ok || !got.Equal(b.clock.Now()) {
		t.Fatalf("LastWritten = %v %v", got, ok)
	}
	b.clock.Advance(time.Second)
	b.retract(factstore.RetractPattern{RecordID: "1", Attribute: ":attr/x", Value: 7})
	b.check(q)
	b.retract(factstore.RetractPattern{RecordID: "1", Attribute: ":attr/x", Value: 6})
	b.check(q)
	b.check(factstore.Query{Find: []string{"?e"}})
	if _, ok := b.pg.LastWritten("1", ":attr/x"); ok {
		t.Fatal("LastWritten after retract should be unknown")
	}
	b.retract(factstore.RetractPattern{RecordID: "1", Attribute: ":attr/y"})
	b.check(factstore.Query{Find: []string{"?e"}}) // last cell gone → entity gone
	b.assert(f(2, "", nil), f(3, ":attr/z", 1))
	b.retract(factstore.RetractPattern{RecordID: "2"})
	b.check(factstore.Query{Find: []string{"?e"}})
	b.checkAsOf(q, &t1)
}

func TestAggregates(t *testing.T) {
	b := newBoth(t)
	b.assert(
		f(1, ":record/type", "u"), f(1, ":attr/amount", 10.0), f(1, ":attr/g", "a"),
		f(2, ":record/type", "u"), f(2, ":attr/amount", 0.1), f(2, ":attr/g", "b"),
		f(3, ":record/type", "u"), f(3, ":attr/amount", 0.2), f(3, ":attr/g", "a"),
		f(4, ":record/type", "u"), f(4, ":attr/amount", "n/a"), f(4, ":attr/g", 5),
		f(5, ":record/type", "u"), f(5, ":attr/g", "5"), // collides with 5 under %v
	)
	aggs := []factstore.Aggregate{{Fn: "count", Over: V("e"), As: "n"}, {Fn: "sum", Over: V("a"), As: "s"}, {Fn: "avg", Over: V("a")}, {Fn: "min", Over: V("a")}, {Fn: "max", Over: V("a")}, {Fn: "median", Over: V("a")}}
	where := []factstore.Clause{pat(":record/type", L("u")), &factstore.Or{Branches: [][]factstore.Clause{{pat(":attr/amount", V("a"))}, {}}}, pat(":attr/g", V("g"))}
	b.check(factstore.Query{Where: where, Aggregates: aggs})
	b.check(factstore.Query{Where: []factstore.Clause{pat(":record/type", L("none"))}, Aggregates: aggs})
	b.check(factstore.Query{Where: []factstore.Clause{pat(":record/type", L("none"))}, Aggregates: aggs, GroupBy: []string{"?g"}})
	before := b.pg.Stats().ClientAggregate
	b.check(factstore.Query{Where: where, Aggregates: aggs, GroupBy: []string{"?g"}}) // 5 vs "5" collide
	if b.pg.Stats().ClientAggregate != before+1 {
		t.Fatal("colliding group keys should roll up client-side")
	}
	b.check(factstore.Query{Where: where[:2], Aggregates: aggs, GroupBy: []string{"?e"}})
	b.assert(f(6, ":record/type", "u"), f(6, ":attr/amount", math.NaN()))
	b.check(factstore.Query{Where: where[:2], Aggregates: aggs})
}

func TestFallbackRulesAndFullText(t *testing.T) {
	b := newBoth(t)
	b.assert(
		f(1, ":record/type", "category"), f(1, ":attr/name", "Tools"),
		f(2, ":record/type", "category"), f(2, ":attr/name", "Power tools"), f(2, ":attr/parent", "Tools"),
		f(3, ":record/type", "category"), f(3, ":attr/name", "Drills"), f(3, ":attr/parent", "Power tools"),
		f(4, ":record/type", "item"), f(4, ":attr/category", "Drills"), f(4, ":attr/note", "Cordless DRILL"),
		f(5, ":record/type", "item"), f(5, ":attr/category", "Paint"),
	)
	rules := []factstore.Rule{
		{Name: "in-tree", Args: []string{"?c", "?root"}, Body: []factstore.Clause{pred("=", V("c"), V("root"))}},
		{Name: "in-tree", Args: []string{"?c", "?root"}, Body: []factstore.Clause{
			&factstore.Pattern{Entity: V("x"), Attribute: ":attr/name", Value: V("c")},
			&factstore.Pattern{Entity: V("x"), Attribute: ":attr/parent", Value: V("p")},
			&factstore.RuleCall{Name: "in-tree", Args: []factstore.Term{V("p"), V("root")}},
		}},
	}
	b.check(factstore.Query{Find: []string{"?e"}, Rules: rules, Where: []factstore.Clause{
		pat(":record/type", L("item")), pat(":attr/category", V("c")),
		&factstore.RuleCall{Name: "in-tree", Args: []factstore.Term{V("c"), L("Tools")}},
	}})
	b.check(factstore.Query{Find: []string{"?e"}, Where: []factstore.Clause{&factstore.FullText{Entity: V("e"), Query: "drill"}}})
	b.check(factstore.Query{Find: []string{"?e"}, Where: []factstore.Clause{pat(":attr/name", V("n")), pred("in", L("Drills"), V("n"))}})
	if b.pg.Stats().Fallback != 3 {
		t.Fatalf("stats %+v, want 3 fallbacks", b.pg.Stats())
	}
}

func TestTenantIsolation(t *testing.T) {
	a, _ := newTestStore(t, WithTenantID("athlete-a"))
	bb := a.WithTenant("athlete-b")
	mustAssert(t, a, f(1, ":record/type", "day"), f(1, ":attr/hrv", 60.0))
	mustAssert(t, bb, f(1, ":record/type", "day"), f(1, ":attr/hrv", 40.0), f(2, ":record/type", "day"))
	q := factstore.Query{Find: []string{"?e", "?h"}, Where: []factstore.Clause{pat(":record/type", L("day")), &factstore.Or{Branches: [][]factstore.Clause{{pat(":attr/hrv", V("h"))}, {}}}}}
	if got := mustQuery(t, a, q); !sameRows(got, [][]any{{1.0, 60.0}}) {
		t.Fatalf("tenant a sees %v", got)
	}
	if got := mustQuery(t, bb, q); !sameRows(got, [][]any{{1.0, 40.0}, {2.0, nil}}) {
		t.Fatalf("tenant b sees %v", got)
	}
	if err := bb.Retract(context.Background(), factstore.RetractPattern{RecordID: "1"}); err != nil {
		t.Fatal(err)
	}
	if got := mustQuery(t, a, q); len(got) != 1 {
		t.Fatalf("retract in b leaked into a: %v", got)
	}
	n, err := bb.PurgeTenant(context.Background())
	if err != nil || n == 0 {
		t.Fatalf("purge: %d %v", n, err)
	}
	if got := mustQuery(t, bb, factstore.Query{Find: []string{"?e"}}); len(got) != 0 {
		t.Fatalf("after purge b sees %v", got)
	}
	if got := mustQuery(t, a, q); len(got) != 1 {
		t.Fatalf("purge of b touched a: %v", got)
	}
}

func TestHistoryIsAppendOnly(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()
	mustAssert(t, s, f(1, ":attr/x", 1))
	mustAssert(t, s, f(1, ":attr/x", 1))
	mustAssert(t, s, f(1, ":attr/x", 2))
	if err := s.Retract(ctx, factstore.RetractPattern{RecordID: "1"}); err != nil {
		t.Fatal(err)
	}
	var ops []string
	rows, err := s.Pool().Query(ctx, "SELECT op || ':' || value::text FROM "+s.sh.factsTable()+" ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var o string
		_ = rows.Scan(&o)
		ops = append(ops, o)
	}
	rows.Close()
	want := []string{"assert:1", "refresh:1", "assert:2", "retract:2"}
	if len(ops) != len(want) {
		t.Fatalf("log = %v, want %v", ops, want)
	}
	for i := range want {
		if ops[i] != want[i] {
			t.Fatalf("log = %v, want %v", ops, want)
		}
	}
}

func TestNonIntegerRecordID(t *testing.T) {
	s, _ := newTestStore(t)
	err := s.Assert(context.Background(), []factstore.Fact{{RecordID: "abc", Attribute: ":attr/x", Value: 1}})
	if err == nil {
		t.Fatal("want error for non-integer record id")
	}
	if _, ok := s.LastWritten("abc", ":attr/x"); ok {
		t.Fatal("LastWritten on a non-integer id should be unknown")
	}
}

func TestFactoryOpensStore(t *testing.T) {
	schema := testSchema(t)
	setupMetrics(t, schema, []metricRow{{id: 1, tenant: "acme", hrv: 50.0}})
	fs, err := Factory(tln.ConnectorSpec{Name: "pg", Plugin: "pg", Config: map[string]string{
		"dsn": testDSN(t), "tenant": "acme", "schema": schema, "migrate": "true",
		"view.day": schema + ".tln_days", "view.day.offset": "100",
	}})
	if err != nil {
		t.Fatal(err)
	}
	s := fs.(*Store)
	defer s.Close()
	mustAssert(t, s, f(1, ":record/type", "note"))
	got := mustQuery(t, s, factstore.Query{Find: []string{"?e", "?t"}, Where: []factstore.Clause{pat(":record/type", V("t"))}})
	if !sameRows(got, [][]any{{1.0, "note"}, {101.0, "day"}}) {
		t.Fatalf("got %v", got)
	}
}

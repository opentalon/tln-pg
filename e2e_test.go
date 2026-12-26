package tlnpg

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/opentalon/tln-language/pkg/factstore"
	"github.com/opentalon/tln-language/pkg/tln"
)

// End-to-end: real tln programs run through tln.Run on Postgres and on
// MemoryStore with identical writes must produce identical results.

type fakeTools struct {
	mu      sync.Mutex
	calls   []string
	handler func(server, tool string, args map[string]any) (any, error)
}

func (f *fakeTools) Call(_ context.Context, server, tool string, args map[string]any) (any, error) {
	f.mu.Lock()
	f.calls = append(f.calls, fmt.Sprintf("%s.%s %v", server, tool, args))
	f.mu.Unlock()
	if f.handler != nil {
		return f.handler(server, tool, args)
	}
	return map[string]any{"ok": true}, nil
}

// runBoth applies setup to both stores, runs src on each, and requires the
// same flagged rows, actions, verdicts and tool calls. It returns the pg
// result.
func runBoth(t *testing.T, b *both, src string, newTools func() *fakeTools) (*tln.Result, *fakeTools) {
	t.Helper()
	ctx := context.Background()
	run := func(store tln.FactStore) (*tln.Result, *fakeTools) {
		opts := []tln.Option{tln.WithFactStore(store)}
		var tools *fakeTools
		if newTools != nil {
			tools = newTools()
			opts = append(opts, tln.WithToolResolver(tools))
		}
		res, err := tln.Run(ctx, src, opts...)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		return res, tools
	}
	memRes, memTools := run(b.mem)
	pgRes, pgTools := run(b.pg)
	compareResults(t, pgRes, memRes)
	if memTools != nil && !reflect.DeepEqual(memTools.calls, pgTools.calls) {
		t.Fatalf("tool calls differ\n pg:  %v\n mem: %v", pgTools.calls, memTools.calls)
	}
	return pgRes, pgTools
}

func compareResults(t *testing.T, got, want *tln.Result) {
	t.Helper()
	if !reflect.DeepEqual(got.Verdicts, want.Verdicts) {
		t.Fatalf("verdicts differ\n pg:  %#v\n mem: %#v", got.Verdicts, want.Verdicts)
	}
	if !reflect.DeepEqual(got.Actions, want.Actions) {
		t.Fatalf("actions differ\n pg:  %#v\n mem: %#v", got.Actions, want.Actions)
	}
	if !reflect.DeepEqual(got.ResolvedNames, want.ResolvedNames) {
		t.Fatalf("resolved names differ\n pg:  %v\n mem: %v", got.ResolvedNames, want.ResolvedNames)
	}
	names := make([]string, 0, len(want.Blocks))
	for n := range want.Blocks {
		names = append(names, n)
	}
	sort.Strings(names)
	if len(got.Blocks) != len(want.Blocks) {
		t.Fatalf("blocks: pg %d, mem %d", len(got.Blocks), len(want.Blocks))
	}
	for _, n := range names {
		g, w := got.Blocks[n], want.Blocks[n]
		if g == nil {
			t.Fatalf("block %q missing on pg", n)
		}
		if !sameRows(g.Flagged, w.Flagged) {
			t.Fatalf("block %q flagged differ\n pg:\n%s mem:\n%s", n, fmtRows(g.Flagged), fmtRows(w.Flagged))
		}
		if !reflect.DeepEqual(g.Vars, w.Vars) {
			t.Fatalf("block %q vars differ\n pg:  %#v\n mem: %#v", n, g.Vars, w.Vars)
		}
	}
}

func flaggedIDs(res *tln.Result, block string) []int {
	var ids []int
	for _, r := range res.Blocks[block].Flagged {
		if len(r) > 0 {
			if f, ok := r[0].(float64); ok {
				ids = append(ids, int(f))
			}
		}
	}
	return ids
}

const rulesSrc = `
define "heavy" {
  attr "km" > 20000
}

rule "Block heavy dispatch" {
  for records where type == "vehicle" and is "heavy"
  block "dispatch"
  reason "{attr.name} has {attr.km} km"
  priority HIGH
}

rule "Approve over budget" {
  for records where type == "vehicle" and attr "cost" * 2 > attr "budget"
  requires approval from role "fleet"
  reason "cost {attr.cost} vs budget {attr.budget}"
}

rule "Read-only is fine" {
  for records where type == "vehicle" and attr "read_only" == true
  allow "read"
  do notify "ops" "{attr.name} read"
}

detect "Old vehicles" {
  for records where type == "vehicle" and attr "year" < 2015
  flag matching items
  label "{attr.name} from {attr.year}"
}

detect "Named trucks" {
  for records where type == "vehicle" and attr "name" starts_with "Tr"
  flag matching items
}
`

func seedVehicles(b *both) {
	b.assert(
		f(1, ":record/type", "vehicle"), f(1, ":attr/name", "Truck 1"), f(1, ":attr/km", 25000.0), f(1, ":attr/cost", 600.0), f(1, ":attr/budget", 1000.0), f(1, ":attr/year", 2012.0),
		f(2, ":record/type", "vehicle"), f(2, ":attr/name", "Van"), f(2, ":attr/km", 9000.0), f(2, ":attr/cost", 100.0), f(2, ":attr/budget", 1000.0), f(2, ":attr/read_only", true), f(2, ":attr/year", 2020.0),
		f(3, ":record/type", "vehicle"), f(3, ":attr/name", "Tractor"), f(3, ":attr/km", 40000), f(3, ":attr/cost", 900), f(3, ":attr/budget", 1000), f(3, ":attr/year", 2019),
		f(4, ":record/type", "depot"), f(4, ":attr/name", "North"), f(4, ":attr/km", 99999.0),
	)
}

func TestE2ERulesVerdictsActions(t *testing.T) {
	b := newBoth(t)
	seedVehicles(b)
	res, _ := runBoth(t, b, rulesSrc, nil)
	if len(res.Verdicts) == 0 || len(res.Actions) == 0 {
		t.Fatalf("expected verdicts and actions, got %#v / %#v", res.Verdicts, res.Actions)
	}
	if got := flaggedIDs(res, "Block heavy dispatch"); !reflect.DeepEqual(got, []int{1, 3}) {
		t.Fatalf("heavy = %v", got)
	}
	// Retract and re-run: the result tracks the store.
	b.retract(factstore.RetractPattern{RecordID: "3", Attribute: ":attr/km"})
	b.retract(factstore.RetractPattern{RecordID: "2"})
	res, _ = runBoth(t, b, rulesSrc, nil)
	if got := flaggedIDs(res, "Block heavy dispatch"); !reflect.DeepEqual(got, []int{1}) {
		t.Fatalf("heavy after retract = %v", got)
	}
}

func TestE2ESeedAndCalculate(t *testing.T) {
	b := newBoth(t)
	const seed = `
test "seed" {
  given {
    record 1 type "depot"
    attr 1 "name" "North"
    record 2 type "depot"
    attr 2 "name" "South"
    record 10 type "usage"
    attr 10 "amount" 120
    record 11 type "usage"
    attr 11 "amount" 95
    record 12 type "usage"
    attr 12 "amount" 160
  }
  when detect "x"
  expect { flagged 0 }
}
`
	for _, s := range []tln.FactStore{b.pg, b.mem} {
		if _, err := tln.Seed(context.Background(), s, seed); err != nil {
			t.Fatalf("Seed: %v", err)
		}
	}
	src := `
detect "High average consumption" {
  for records where type == "depot"
  calculate avg_use from records where type == "usage" of attr "amount" average
  having avg_use > 100
  flag matching items
  label "{attr.name}: fleet averaging {avg_use}"
}

detect "Total consumption" {
  for records where type == "depot"
  calculate total_use from records where type == "usage" of attr "amount" sum
  having total_use > 1000
  flag matching items
}
`
	res, _ := runBoth(t, b, src, nil)
	if got := flaggedIDs(res, "High average consumption"); !reflect.DeepEqual(got, []int{1, 2}) {
		t.Fatalf("flagged = %v", got)
	}
}

func TestE2ELearnedThreshold(t *testing.T) {
	b := newBoth(t)
	var facts []factstore.Fact
	for i := 1; i <= 40; i++ {
		facts = append(facts, f(i, ":record/type", "req"), f(i, ":attr/latency", float64(10+i*i%97)))
	}
	b.assert(facts...)
	src := `
detect "Slow request" {
  for records where type == "req" and attr "latency" > learned_threshold p90 of attr "latency" over last 30 days
  flag matching items
}
`
	res, _ := runBoth(t, b, src, nil)
	if n := len(res.Blocks["Slow request"].Flagged); n == 0 || n == 40 {
		t.Fatalf("learned threshold flagged %d of 40", n)
	}
}

func TestE2EWasAgo(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	b := newBoth(t)
	b.clock.Set(now.AddDate(0, 0, -120))
	b.assert(
		f(1, ":record/type", "machine"), f(1, ":record/status", "certified"),
		f(2, ":record/type", "machine"), f(2, ":record/status", "defective"),
		f(3, ":record/type", "machine"), f(3, ":record/status", "certified"),
	)
	b.clock.Set(now.AddDate(0, 0, -10))
	b.assert(f(1, ":record/status", "defective"))
	b.clock.Set(now.AddDate(0, 0, -100))
	b.retract(factstore.RetractPattern{RecordID: "3", Attribute: ":record/status"})
	b.clock.Set(now.AddDate(0, 0, -5))
	b.assert(f(3, ":record/status", "defective"))
	b.clock.Set(now)
	src := `
detect "Certification regressed" {
  for records where type == "machine" and status == "defective" and was (status == "certified") 90 days ago
  flag matching items
}
`
	res, _ := runBoth(t, b, src, nil)
	if got := flaggedIDs(res, "Certification regressed"); !reflect.DeepEqual(got, []int{1}) {
		t.Fatalf("regressed = %v, want [1] (3 lost its certification 100 days ago)", got)
	}
}

func TestE2EEnrichStaleness(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	b := newBoth(t)
	b.clock.Set(now.Add(-3 * time.Hour))
	b.assert(
		f(1, ":record/type", "code_unit"), f(1, ":attr/unit.name", "a.rb"), f(1, ":attr/unit.verdict", "ok"),
		f(2, ":record/type", "code_unit"), f(2, ":attr/unit.name", "b.rb"), f(2, ":attr/unit.verdict", "ok"),
	)
	b.clock.Set(now.Add(-10 * time.Minute))
	b.assert(f(2, ":attr/unit.verdict", "ok")) // a refresh: same value, new write-time
	b.clock.Set(now)
	src := `
enrich "Review units" {
  for records where type == "code_unit"
  stale_after 1 hour
  tool "llm" "review" {
    unit attr "unit.name"
  }
  update attr "unit.verdict" from result.verdict
}

rule "Flag mismatches" {
  for records where type == "code_unit" and attr "unit.verdict" == "mismatch"
  block "merge"
}
`
	tools := func() *fakeTools {
		return &fakeTools{handler: func(_, _ string, args map[string]any) (any, error) {
			return map[string]any{"verdict": "mismatch"}, nil
		}}
	}
	res, pgTools := runBoth(t, b, src, tools)
	if len(pgTools.calls) != 1 {
		t.Fatalf("tool calls = %v, want only the stale unit reviewed", pgTools.calls)
	}
	if len(res.Verdicts) != 1 || res.Verdicts[0].EntityID != 1 {
		t.Fatalf("verdicts = %#v", res.Verdicts)
	}
	if ts, ok := b.pg.LastWritten("1", ":attr/unit.verdict"); !ok || !ts.Equal(now) {
		t.Fatalf("enrich write-time = %v %v", ts, ok)
	}
}

func TestE2ETenantIsolation(t *testing.T) {
	a, _ := newTestStore(t, WithTenantID("athlete-a"))
	bStore := a.WithTenant("athlete-b")
	mustAssert(t, a, f(1, ":record/type", "day"), f(1, ":attr/hrv", 30.0), f(2, ":record/type", "day"), f(2, ":attr/hrv", 70.0))
	mustAssert(t, bStore, f(1, ":record/type", "day"), f(1, ":attr/hrv", 80.0))
	src := `
detect "Low HRV" {
  for records where type == "day" and attr "hrv" < 50
  flag matching items
}
`
	ra, err := tln.Run(context.Background(), src, tln.WithFactStore(a))
	if err != nil {
		t.Fatal(err)
	}
	rb, err := tln.Run(context.Background(), src, tln.WithFactStore(bStore))
	if err != nil {
		t.Fatal(err)
	}
	if got := flaggedIDs(ra, "Low HRV"); !reflect.DeepEqual(got, []int{1}) {
		t.Fatalf("tenant a flagged %v", got)
	}
	if got := flaggedIDs(rb, "Low HRV"); len(got) != 0 {
		t.Fatalf("tenant b flagged %v (tenant a's facts leaked)", got)
	}
}

func TestE2EOverView(t *testing.T) {
	schema := testSchema(t)
	setupMetrics(t, schema, []metricRow{
		{id: 1, tenant: "acme", hrv: 35.0, sleep: 5.5, note: "late shift"},
		{id: 2, tenant: "acme", hrv: 70.0, sleep: 8.0},
		{id: 3, tenant: "acme", hrv: 41.0},
		{id: 4, tenant: "other", hrv: 20.0, sleep: 4.0},
	})
	clock := newClock()
	clock.Set(viewT0.Add(time.Hour))
	pg, err := New(context.Background(), testDSN(t), WithTable(schema, "facts"), WithMigrate(true), WithClock(clock.Now), WithTenantID("acme"),
		WithView(View{Type: "day", Relation: schema + ".tln_days"}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pg.Close)
	mem := factstore.NewMemoryStore()
	mem.SetClock(func() time.Time { return viewT0 })
	mustAssert(t, mem, memFacts([]metricRow{
		{id: 1, tenant: "acme", hrv: 35.0, sleep: 5.5, note: "late shift"},
		{id: 2, tenant: "acme", hrv: 70.0, sleep: 8.0},
		{id: 3, tenant: "acme", hrv: 41.0},
	}, "acme", 0)...)
	mem.SetClock(clock.Now)
	b := &both{t: t, pg: pg, mem: mem, clock: clock}
	src := `
define "under_recovered" {
  attr "hrv" < 45
}

rule "Rest day" {
  for records where type == "day" and is "under_recovered" and attr "sleep" < 6
  block "hard_training"
  reason "hrv {attr.hrv}, slept {attr.sleep}h"
}

rule "Check in" {
  for records where type == "day" and is "under_recovered"
  do message "coach" "day {attr.hrv}"
}
`
	res, _ := runBoth(t, b, src, nil)
	if len(res.Verdicts) != 1 || res.Verdicts[0].EntityID != 1 {
		t.Fatalf("verdicts %#v", res.Verdicts)
	}
	if len(res.Actions) != 2 {
		t.Fatalf("actions %#v", res.Actions)
	}
	// A coach's correction lands in the log and shadows the view value.
	b.assert(f(3, ":attr/sleep", 5.0))
	res, _ = runBoth(t, b, src, nil)
	if len(res.Verdicts) != 2 {
		t.Fatalf("after correction verdicts %#v", res.Verdicts)
	}
	if ts, ok := pg.LastWritten("2", ":attr/hrv"); !ok || !ts.Equal(viewT0) {
		t.Fatalf("view freshness = %v %v, want updated_at", ts, ok)
	}
}

package tlnpg

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/opentalon/tln-language/pkg/factstore"
	"github.com/opentalon/tln-language/pkg/tln"
)

// A server keeps ONE store (and pool) with `tenant_from "athlete_id"`; each
// run names its athlete with tln.WithContext.

const athleteKey = "athlete_id"

func forAthlete(id any) context.Context {
	return factstore.WithRunContext(context.Background(), map[string]any{athleteKey: id})
}

func runFor(t *testing.T, s *Store, athlete any, src string, extra ...tln.Option) *tln.Result {
	t.Helper()
	opts := append([]tln.Option{tln.WithFactStore(s), tln.WithContext(map[string]any{athleteKey: athlete})}, extra...)
	res, err := tln.Run(context.Background(), src, opts...)
	if err != nil {
		t.Fatalf("Run for %v: %v", athlete, err)
	}
	return res
}

const hrvSrc = `
detect "Low HRV" {
  for records where type == "day" and attr "hrv" < 50
  flag matching items
}

rule "Rest day" {
  for records where type == "day" and attr "hrv" < 50
  block "hard_training"
  reason "hrv {attr.hrv}"
}
`

func TestTenantFromContextIsolation(t *testing.T) {
	s, _ := newTestStore(t, WithTenantFromContext(athleteKey))
	if s.Tenant() != "" || s.TenantFrom() != athleteKey {
		t.Fatalf("Tenant() = %q, TenantFrom() = %q", s.Tenant(), s.TenantFrom())
	}

	// The same entity ids in both tenants, written through the one store.
	if err := s.Assert(forAthlete("athlete-17"), []factstore.Fact{
		f(1, ":record/type", "day"), f(1, ":attr/hrv", 30.0),
		f(2, ":record/type", "day"), f(2, ":attr/hrv", 70.0),
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Assert(forAthlete("athlete-42"), []factstore.Fact{
		f(1, ":record/type", "day"), f(1, ":attr/hrv", 80.0),
		f(3, ":record/type", "day"), f(3, ":attr/hrv", 40.0),
	}); err != nil {
		t.Fatal(err)
	}

	r17 := runFor(t, s, "athlete-17", hrvSrc)
	r42 := runFor(t, s, "athlete-42", hrvSrc)
	if got := flaggedIDs(r17, "Low HRV"); !reflect.DeepEqual(got, []int{1}) {
		t.Fatalf("athlete-17 flagged %v, want [1]", got)
	}
	if got := flaggedIDs(r42, "Low HRV"); !reflect.DeepEqual(got, []int{3}) {
		t.Fatalf("athlete-42 flagged %v, want [3] (athlete-17's day 1 must not leak)", got)
	}
	if len(r17.Verdicts) != 1 || r17.Verdicts[0].EntityID != 1 || r17.Verdicts[0].Reason != "hrv 30" {
		t.Fatalf("athlete-17 verdicts %#v", r17.Verdicts)
	}
	if len(r42.Verdicts) != 1 || r42.Verdicts[0].EntityID != 3 {
		t.Fatalf("athlete-42 verdicts %#v", r42.Verdicts)
	}

	// Writes stay in their tenant: a retract for 42 leaves 17's cell alone.
	if err := s.Retract(forAthlete("athlete-42"), factstore.RetractPattern{RecordID: "1"}); err != nil {
		t.Fatal(err)
	}
	q := factstore.Query{Find: []string{"?e", "?h"}, Where: []factstore.Clause{pat(":attr/hrv", V("h"))}}
	got17, err := s.Query(forAthlete("athlete-17"), q)
	if err != nil {
		t.Fatal(err)
	}
	if !sameRows(got17, [][]any{{1.0, 30.0}, {2.0, 70.0}}) {
		t.Fatalf("athlete-17 after 42's retract:\n%s", fmtRows(got17))
	}
	got42, err := s.Query(forAthlete("athlete-42"), q)
	if err != nil {
		t.Fatal(err)
	}
	if !sameRows(got42, [][]any{{3.0, 40.0}}) {
		t.Fatalf("athlete-42:\n%s", fmtRows(got42))
	}

	// Integers are accepted and formatted in base 10.
	if err := s.Assert(forAthlete(17), []factstore.Fact{f(9, ":attr/hrv", 1.0)}); err != nil {
		t.Fatal(err)
	}
	if rows, err := s.Query(forAthlete("17"), q); err != nil || !sameRows(rows, [][]any{{9.0, 1.0}}) {
		t.Fatalf("int tenant 17 read back as \"17\": %v\n%s", err, fmtRows(rows))
	}
}

func TestTenantFromContextFailsClosed(t *testing.T) {
	s, _ := newTestStore(t, WithTenantFromContext(athleteKey))
	if err := s.Assert(forAthlete("athlete-17"), []factstore.Fact{f(1, ":record/type", "day"), f(1, ":attr/hrv", 30.0)}); err != nil {
		t.Fatal(err)
	}
	// Facts under the empty tenant must never be reachable by a context store.
	if err := s.WithTenant("").Assert(context.Background(), []factstore.Fact{f(5, ":record/type", "day"), f(5, ":attr/hrv", 10.0)}); err != nil {
		t.Fatal(err)
	}

	// A run without the context value is an error, not a read of some
	// default tenant.
	_, err := tln.Run(context.Background(), hrvSrc, tln.WithFactStore(s))
	if !errors.Is(err, ErrNoTenant) {
		t.Fatalf("Run without context: err = %v, want ErrNoTenant", err)
	}
	_, err = tln.Run(context.Background(), hrvSrc, tln.WithFactStore(s), tln.WithContext(map[string]any{"other": "x"}))
	if !errors.Is(err, ErrNoTenant) {
		t.Fatalf("Run with the wrong key: err = %v, want ErrNoTenant", err)
	}

	q := factstore.Query{Find: []string{"?e"}, Where: []factstore.Clause{pat(":record/type", factstore.Lit("day"))}}
	for name, ctx := range map[string]context.Context{
		"no run context": context.Background(),
		"empty string":   forAthlete(""),
		"blank string":   forAthlete("  "),
		"nil":            forAthlete(nil),
		"float":          forAthlete(17.0),
		"bool":           forAthlete(true),
	} {
		check := func(op string, err error) {
			t.Helper()
			if !errors.Is(err, ErrNoTenant) {
				t.Errorf("%s / %s: err = %v, want ErrNoTenant", name, op, err)
			}
		}
		_, err := s.Query(ctx, q)
		check("Query", err)
		_, err = s.QueryAsOf(ctx, q, time.Now())
		check("QueryAsOf", err)
		check("Assert", s.Assert(ctx, []factstore.Fact{f(7, ":record/type", "day")}))
		check("Retract", s.Retract(ctx, factstore.RetractPattern{RecordID: "1"}))
		check("LogResult", s.LogResult(ctx, "run", &tln.Result{}))
		_, err = s.Decisions(ctx, "run")
		check("Decisions", err)
		_, err = s.PurgeTenant(ctx)
		check("PurgeTenant", err)
		if _, ok := s.LastWrittenContext(ctx, "1", ":attr/hrv"); ok {
			t.Errorf("%s / LastWrittenContext reported a write time", name)
		}
	}
	// The ctx-free LastWritten cannot know the tenant: always unknown.
	if _, ok := s.LastWritten("1", ":attr/hrv"); ok {
		t.Error("legacy LastWritten answered on a tenant_from store")
	}
	if _, ok := s.LastWritten("5", ":attr/hrv"); ok {
		t.Error("legacy LastWritten answered for the empty tenant")
	}

	// Nothing above wrote anything: athlete-17 still has exactly its fact.
	rows, err := s.Query(forAthlete("athlete-17"), q)
	if err != nil || !sameRows(rows, [][]any{{1.0}}) {
		t.Fatalf("athlete-17 after refused ops: %v\n%s", err, fmtRows(rows))
	}
}

func TestTenantFromContextWithTenantPins(t *testing.T) {
	s, _ := newTestStore(t, WithTenantFromContext(athleteKey))
	if err := s.Assert(forAthlete("athlete-17"), []factstore.Fact{f(1, ":record/type", "day")}); err != nil {
		t.Fatal(err)
	}
	pinned := s.WithTenant("athlete-17")
	if pinned.TenantFrom() != "" || pinned.Tenant() != "athlete-17" {
		t.Fatalf("pinned: Tenant %q TenantFrom %q", pinned.Tenant(), pinned.TenantFrom())
	}
	// The pinned copy ignores the run context (even another athlete's).
	rows, err := pinned.Query(forAthlete("athlete-42"), factstore.Query{Find: []string{"?e"}, Where: []factstore.Clause{pat(":record/type", factstore.Lit("day"))}})
	if err != nil || !sameRows(rows, [][]any{{1.0}}) {
		t.Fatalf("pinned query: %v\n%s", err, fmtRows(rows))
	}
	n, err := pinned.PurgeTenant(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("purge via pinned copy: %d %v", n, err)
	}
}

func TestTenantFromContextOverView(t *testing.T) {
	schema := testSchema(t)
	setupMetrics(t, schema, []metricRow{
		{id: 1, tenant: "athlete-17", hrv: 35.0, sleep: 5.5},
		{id: 2, tenant: "athlete-17", hrv: 70.0, sleep: 8.0},
		{id: 3, tenant: "athlete-42", hrv: 20.0, sleep: 4.0},
		{id: 4, tenant: "athlete-42", hrv: 90.0, sleep: 9.0},
	})
	s, err := New(context.Background(), testDSN(t), WithTable(schema, "facts"), WithMigrate(true),
		WithTenantFromContext(athleteKey), WithView(View{Type: "day", Relation: schema + ".tln_days"}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	src := `
rule "Rest day" {
  for records where type == "day" and attr "hrv" < 45 and attr "sleep" < 6
  block "hard_training"
}`
	if v := runFor(t, s, "athlete-17", src).Verdicts; len(v) != 1 || v[0].EntityID != 1 {
		t.Fatalf("athlete-17 verdicts %#v, want only view row 1", v)
	}
	if v := runFor(t, s, "athlete-42", src).Verdicts; len(v) != 1 || v[0].EntityID != 3 {
		t.Fatalf("athlete-42 verdicts %#v, want only view row 3", v)
	}
	if _, err := tln.Run(context.Background(), src, tln.WithFactStore(s)); !errors.Is(err, ErrNoTenant) {
		t.Fatalf("view read without context: %v", err)
	}
	if ts, ok := s.LastWrittenContext(forAthlete("athlete-17"), "2", ":attr/hrv"); !ok || !ts.Equal(viewT0) {
		t.Fatalf("view freshness for athlete-17 = %v %v", ts, ok)
	}
	if _, ok := s.LastWrittenContext(forAthlete("athlete-42"), "2", ":attr/hrv"); ok {
		t.Fatal("athlete-42 sees athlete-17's view row write time")
	}
}

func TestTenantFromContextEnrichStaleness(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	clock := newClock()
	s, _ := newTestStore(t, WithTenantFromContext(athleteKey), WithClock(clock.Now))

	// Same record id in both tenants: stale for 17, fresh for 42.
	clock.Set(now.Add(-3 * time.Hour))
	for _, a := range []string{"athlete-17", "athlete-42"} {
		if err := s.Assert(forAthlete(a), []factstore.Fact{f(1, ":record/type", "session"), f(1, ":attr/load", 10.0)}); err != nil {
			t.Fatal(err)
		}
	}
	clock.Set(now.Add(-10 * time.Minute))
	if err := s.Assert(forAthlete("athlete-42"), []factstore.Fact{f(1, ":attr/load", 10.0)}); err != nil { // refresh
		t.Fatal(err)
	}
	clock.Set(now)

	src := `
enrich "Refresh load" {
  for records where type == "session"
  stale_after 1 hour
  tool "coach" "load" {
    athlete context.athlete_id
  }
  update attr "load" from result.load
}

rule "Overload" {
  for records where type == "session" and attr "load" > 100
  block "intervals"
}`
	newTools := func() *fakeTools {
		return &fakeTools{handler: func(_, _ string, _ map[string]any) (any, error) {
			return map[string]any{"load": 150.0}, nil
		}}
	}
	t17 := newTools()
	r17 := runFor(t, s, "athlete-17", src, tln.WithToolResolver(t17))
	if len(t17.calls) != 1 || !strings.Contains(t17.calls[0], "athlete:athlete-17") {
		t.Fatalf("athlete-17 tool calls %v, want one refresh carrying its id", t17.calls)
	}
	if len(r17.Verdicts) != 1 {
		t.Fatalf("athlete-17 verdicts %#v", r17.Verdicts)
	}
	t42 := newTools()
	r42 := runFor(t, s, "athlete-42", src, tln.WithToolResolver(t42))
	if len(t42.calls) != 0 {
		t.Fatalf("athlete-42 is fresh, but the tool was called: %v", t42.calls)
	}
	if len(r42.Verdicts) != 0 {
		t.Fatalf("athlete-42 got athlete-17's refreshed load: %#v", r42.Verdicts)
	}
	if ts, ok := s.LastWrittenContext(forAthlete("athlete-17"), "1", ":attr/load"); !ok || !ts.Equal(now) {
		t.Fatalf("athlete-17 load write-time = %v %v, want the enrich write", ts, ok)
	}
	if ts, ok := s.LastWrittenContext(forAthlete("athlete-42"), "1", ":attr/load"); !ok || !ts.Equal(now.Add(-10*time.Minute)) {
		t.Fatalf("athlete-42 load write-time = %v %v", ts, ok)
	}
}

func TestTenantFromContextDecisionLog(t *testing.T) {
	clock := newClock()
	s, _ := newTestStore(t, WithTenantFromContext(athleteKey), WithClock(clock.Now))
	for _, a := range []string{"athlete-17", "athlete-42"} {
		if err := s.Assert(forAthlete(a), []factstore.Fact{f(1, ":record/type", "day"), f(1, ":attr/hrv", 30.0)}); err != nil {
			t.Fatal(err)
		}
	}
	res := runFor(t, s, "athlete-17", hrvSrc)
	if err := s.LogResult(forAthlete("athlete-17"), "run-1", res); err != nil {
		t.Fatal(err)
	}
	rows, err := s.Decisions(forAthlete("athlete-17"), "run-1")
	if err != nil || len(rows) != len(res.Verdicts)+len(res.Actions) || len(rows) == 0 {
		t.Fatalf("athlete-17 decisions %d (%v), want %d", len(rows), err, len(res.Verdicts)+len(res.Actions))
	}
	for _, d := range rows {
		if d.Tenant != "athlete-17" {
			t.Fatalf("decision logged under %q", d.Tenant)
		}
	}
	if other, err := s.Decisions(forAthlete("athlete-42"), "run-1"); err != nil || len(other) != 0 {
		t.Fatalf("athlete-42 sees %d of athlete-17's decisions (%v)", len(other), err)
	}

	// Erasure is per tenant too: purging 42 leaves 17's facts and log.
	if _, err := s.PurgeTenant(forAthlete("athlete-42")); err != nil {
		t.Fatal(err)
	}
	if rows, err := s.Decisions(forAthlete("athlete-17"), "run-1"); err != nil || len(rows) == 0 {
		t.Fatalf("athlete-17's log after purging 42: %d %v", len(rows), err)
	}
	if got := flaggedIDs(runFor(t, s, "athlete-17", hrvSrc), "Low HRV"); !reflect.DeepEqual(got, []int{1}) {
		t.Fatalf("athlete-17 after purging 42 flagged %v", got)
	}
	if got := flaggedIDs(runFor(t, s, "athlete-42", hrvSrc), "Low HRV"); len(got) != 0 {
		t.Fatalf("athlete-42 after purge flagged %v", got)
	}
}

func TestTenantFromConfig(t *testing.T) {
	opts, _, err := optionsFromConfig("pg", map[string]string{"dsn": "x", "tenant_from": athleteKey})
	if err != nil {
		t.Fatal(err)
	}
	var c config
	for _, o := range opts {
		o(&c)
	}
	if c.from != athleteKey || c.tenantSet {
		t.Fatalf("config %+v", c)
	}
	for _, bad := range []map[string]string{
		{"dsn": "x", "tenant": "acme", "tenant_from": athleteKey},
		{"dsn": "x", "tenant": "", "tenant_from": athleteKey},
		{"dsn": "x", "tenant_from": ""},
	} {
		if _, _, err := optionsFromConfig("pg", bad); err == nil {
			t.Errorf("config %v should fail", bad)
		}
	}
	// The Go options are just as exclusive (checked before connecting).
	if _, err := New(context.Background(), "postgres://127.0.0.1:1/none", WithTenantID("acme"), WithTenantFromContext(athleteKey)); err == nil || !strings.Contains(err.Error(), "mutually exclusive") {
		t.Fatalf("both options: err = %v", err)
	}
}

func TestFactoryTenantFrom(t *testing.T) {
	schema := testSchema(t)
	fs, err := Factory(tln.ConnectorSpec{Name: "pg", Plugin: "pg", Config: map[string]string{
		"dsn": testDSN(t), "tenant_from": athleteKey, "schema": schema, "migrate": "true",
	}})
	if err != nil {
		t.Fatal(err)
	}
	s := fs.(*Store)
	defer s.Close()
	if s.TenantFrom() != athleteKey {
		t.Fatalf("TenantFrom = %q", s.TenantFrom())
	}
	if err := s.Assert(context.Background(), []factstore.Fact{f(1, ":record/type", "day")}); !errors.Is(err, ErrNoTenant) {
		t.Fatalf("assert without context: %v", err)
	}
}

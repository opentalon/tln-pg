package tlnpg

import (
	"context"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/opentalon/tln-language/pkg/factstore"
	"github.com/opentalon/tln-language/pkg/tln"
)

func TestDecisionLogRoundTrip(t *testing.T) {
	b := newBoth(t, WithTenantID("acme"))
	seedVehicles(b)
	res, err := tln.Run(context.Background(), rulesSrc, tln.WithFactStore(b.pg))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Verdicts) == 0 || len(res.Actions) == 0 {
		t.Fatalf("need verdicts and actions, got %#v %#v", res.Verdicts, res.Actions)
	}
	ctx := context.Background()
	if err := b.pg.LogResult(ctx, "run-1", res); err != nil {
		t.Fatal(err)
	}
	rows, err := b.pg.Decisions(ctx, "run-1")
	if err != nil {
		t.Fatal(err)
	}
	var verdicts []tln.Verdict
	var actions []tln.Action
	for i, d := range rows {
		if d.Seq != i || d.RunID != "run-1" || d.Tenant != "acme" || !d.LoggedAt.Equal(b.clock.Now()) {
			t.Fatalf("row %d: %+v", i, d)
		}
		switch d.Kind {
		case "verdict":
			verdicts = append(verdicts, d.Verdict())
		case "action":
			actions = append(actions, d.Action())
		}
	}
	if !reflect.DeepEqual(verdicts, res.Verdicts) {
		t.Fatalf("verdicts\n got %#v\nwant %#v", verdicts, res.Verdicts)
	}
	if !reflect.DeepEqual(actions, res.Actions) {
		t.Fatalf("actions\n got %#v\nwant %#v", actions, res.Actions)
	}

	// The README's "why did my plan change?" queries run as written.
	readme, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	sec := string(readme)
	sec = sec[strings.Index(sec, "## Decision log"):]
	sec = sec[strings.Index(sec, "```sql\n")+7:]
	sec = sec[:strings.Index(sec, "```")]
	for _, q := range strings.Split(sec, ";") {
		if strings.TrimSpace(strings.Join(nonComment(q), "")) == "" {
			continue
		}
		q = strings.ReplaceAll(q, "tln.decisions", b.pg.sh.decisionsTable())
		rows, err := b.pg.Pool().Query(ctx, q)
		if err != nil {
			t.Fatalf("README query: %v\n%s", err, q)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatalf("README query: %v\n%s", err, q)
		}
	}

	// Tenant scoping: another tenant neither sees nor purges acme's log.
	other := b.pg.WithTenant("other")
	if rows, err := other.Decisions(ctx, "run-1"); err != nil || len(rows) != 0 {
		t.Fatalf("other tenant sees %d rows (%v)", len(rows), err)
	}
	if _, err := other.PurgeTenant(ctx); err != nil {
		t.Fatal(err)
	}
	if rows, _ := b.pg.Decisions(ctx, "run-1"); len(rows) != len(res.Verdicts)+len(res.Actions) {
		t.Fatalf("acme rows after other's purge: %d", len(rows))
	}
	// Append-only: a second run adds rows, the first run's stay.
	if err := b.pg.LogResult(ctx, "run-2", res); err != nil {
		t.Fatal(err)
	}
	if rows, _ := b.pg.Decisions(ctx, "run-1"); len(rows) != len(res.Verdicts)+len(res.Actions) {
		t.Fatalf("run-1 changed after run-2: %d", len(rows))
	}
	if _, err := b.pg.PurgeTenant(ctx); err != nil {
		t.Fatal(err)
	}
	if rows, _ := b.pg.Decisions(ctx, "run-1"); len(rows) != 0 {
		t.Fatalf("purge left %d decision rows", len(rows))
	}
}

func nonComment(q string) []string {
	var out []string
	for _, l := range strings.Split(q, "\n") {
		if !strings.HasPrefix(strings.TrimSpace(l), "--") {
			out = append(out, l)
		}
	}
	return out
}

func TestConcurrentWritersSameEntity(t *testing.T) {
	s, _ := newTestStore(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	errs := make(chan error, 40)
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- s.Assert(ctx, []factstore.Fact{f(1, ":attr/x", float64(i)), f(1, ":attr/y", "v")})
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	rows := mustQuery(t, s, factstore.Query{Find: []string{"?e", "?x"}, Where: []factstore.Clause{pat(":attr/x", V("x"))}})
	if len(rows) != 1 {
		t.Fatalf("want one live value per cell, got %v", rows)
	}
}

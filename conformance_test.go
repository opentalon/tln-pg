package tlnpg

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/opentalon/tln-language/pkg/factstore"
)

// Differential conformance: random fact histories and random queries run on
// MemoryStore (the reference) and on Postgres must give identical results —
// same rows, same order, same Go types. Deterministic per seed:
//
//	TLN_PG_SEED=7 TLN_PG_WORLDS=200 scripts/test-pg.sh -run TestConformance
//
// A failure is shrunk (clauses dropped while it still fails) and printed
// with the facts and the generated SQL.

var genAttrs = []string{":record/type", ":attr/a", ":attr/b", ":attr/s", ":attr/l", ":attr/n"}

var genStrings = []string{"", "a", "ab", "abc", "b", "ba", "A", "5", "über", "x y", "vehicle", "depot"}

type gen struct {
	r     *rand.Rand
	attrs []string // attributes patterns draw from (default genAttrs)
}

func (g *gen) attr() string {
	if len(g.attrs) > 0 {
		return g.attrs[g.pick(len(g.attrs))]
	}
	return genAttrs[g.pick(len(genAttrs))]
}

func (g *gen) pick(n int) int { return g.r.Intn(n) }

func (g *gen) chance(p float64) bool { return g.r.Float64() < p }

var times = []time.Time{
	time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC),
	time.Date(2025, 6, 7, 8, 9, 10, 500000000, time.UTC),
}

func (g *gen) scalar() any {
	switch x := g.r.Float64(); {
	case x < 0.32:
		return []float64{-1, 0, 0.5, 1, 2, 3, 10, 2.5, 0.1, 0.2, 0.30000000000000004}[g.pick(11)]
	case x < 0.42:
		return []int{0, 1, 2, 3, 10}[g.pick(5)]
	case x < 0.46:
		return int64(g.pick(4))
	case x < 0.75:
		return genStrings[g.pick(len(genStrings))]
	case x < 0.85:
		return g.chance(0.5)
	case x < 0.88:
		return []float64{math.NaN(), math.Inf(1), math.Inf(-1), math.Copysign(0, -1)}[g.pick(4)]
	case x < 0.90:
		return times[g.pick(len(times))]
	case x < 0.92:
		return float32(1.5)
	}
	return []float64{1, 2, 3}[g.pick(3)]
}

func (g *gen) value() any {
	switch x := g.r.Float64(); {
	case x < 0.04:
		return nil
	case x < 0.12:
		n := g.pick(4)
		l := make([]any, n)
		for i := range l {
			if g.chance(0.6) {
				l[i] = genStrings[g.pick(len(genStrings))]
			} else {
				l[i] = g.scalar()
			}
		}
		return l
	case x < 0.15:
		return []string{genStrings[g.pick(len(genStrings))], genStrings[g.pick(len(genStrings))]}
	}
	return g.scalar()
}

func isSlice(v any) bool {
	switch v.(type) {
	case []any, []string:
		return true
	}
	return false
}

// sameSliceType reports whether MemoryStore's == would panic on a, b.
func sameSliceType(a, b any) bool {
	switch a.(type) {
	case []any:
		_, ok := b.([]any)
		return ok
	case []string:
		_, ok := b.([]string)
		return ok
	}
	return false
}

func (g *gen) term(vars []string, literalP float64) factstore.Term {
	if g.chance(literalP) {
		return factstore.Lit(g.scalar())
	}
	return factstore.Var(vars[g.pick(len(vars))])
}

var genOps = []string{"<", "<=", ">", ">=", "==", "!=", "starts_with", "ends_with", "contains", "in", "not_in", "=", "bogus"}

func (g *gen) clause(depth int, allowFallback bool) factstore.Clause {
	vars := []string{"?x", "?y", "?z", "?e"}
	x := g.r.Float64()
	if depth >= 2 && x > 0.6 {
		x = g.r.Float64() * 0.6
	}
	switch {
	case x < 0.38:
		attr := g.attr()
		if g.chance(0.04) {
			attr = ":attr/missing"
		}
		var v factstore.Term
		switch y := g.r.Float64(); {
		case y < 0.5:
			v = factstore.Var(vars[g.pick(3)])
		case y < 0.8:
			v = factstore.Lit(g.scalar())
		}
		return &factstore.Pattern{Entity: factstore.Var("e"), Attribute: attr, Value: v}
	case x < 0.62:
		op := genOps[g.pick(len(genOps))]
		p := &factstore.Predicate{Op: op, Left: g.term(vars, 0.15), Right: g.term(vars, 0.7)}
		if op == "in" || op == "not_in" {
			switch {
			case allowFallback && g.chance(0.1):
				p.Right = factstore.Var(vars[g.pick(3)])
			case g.chance(0.85):
				n := g.pick(4)
				set := make([]any, n)
				for i := range set {
					set[i] = g.scalar()
				}
				if g.chance(0.1) {
					set = append(set, nil)
				}
				p.Right = factstore.Lit(set)
			}
		}
		if (op == "starts_with" || op == "ends_with" || op == "contains") && g.chance(0.7) {
			p.Right = factstore.Lit(genStrings[g.pick(len(genStrings))])
		}
		return p
	case x < 0.76:
		n := 1 + g.pick(2)
		body := make([]factstore.Clause, n)
		for i := range body {
			body[i] = g.clause(depth+1, allowFallback)
		}
		return &factstore.Not{Body: body}
	case x < 0.92:
		nb := g.pick(4)
		o := &factstore.Or{}
		for i := 0; i < nb; i++ {
			n := g.pick(3)
			br := make([]factstore.Clause, n)
			for j := range br {
				br[j] = g.clause(depth+1, allowFallback)
			}
			o.Branches = append(o.Branches, br)
		}
		return o
	}
	if !allowFallback {
		return g.clause(depth, false)
	}
	if g.chance(0.5) {
		ft := &factstore.FullText{Entity: factstore.Var("e"), Query: genStrings[1+g.pick(len(genStrings)-1)]}
		if g.chance(0.4) {
			ft.Attribute = g.attr()
		}
		return ft
	}
	arg := factstore.Var("e")
	if g.chance(0.5) {
		arg = factstore.Lit(g.scalar())
	}
	return &factstore.RuleCall{Name: "has_a", Args: []factstore.Term{arg}}
}

var hasARules = []factstore.Rule{
	{Name: "has_a", Args: []string{"?v"}, Body: []factstore.Clause{&factstore.Pattern{Entity: factstore.Var("o"), Attribute: ":attr/a", Value: factstore.Var("v")}}},
	{Name: "has_a", Args: []string{"?v"}, Body: []factstore.Clause{&factstore.Pattern{Entity: factstore.Var("o"), Attribute: ":attr/n", Value: factstore.Var("v")}, &factstore.Predicate{Op: ">", Left: factstore.Var("v"), Right: factstore.Lit(1)}}},
}

func (g *gen) query() factstore.Query {
	allowFallback := g.chance(0.15)
	q := factstore.Query{}
	n := g.pick(5)
	for i := 0; i < n; i++ {
		q.Where = append(q.Where, g.clause(0, allowFallback))
	}
	if allowFallback {
		q.Rules = hasARules
	}
	if g.chance(0.28) {
		fns := []string{"count", "sum", "avg", "min", "max", "total", "median"}
		na := 1 + g.pick(3)
		for i := 0; i < na; i++ {
			over := factstore.Var([]string{"?x", "?y", "?z", "?e"}[g.pick(4)])
			if g.chance(0.05) {
				over = factstore.Term{}
			}
			q.Aggregates = append(q.Aggregates, factstore.Aggregate{Fn: fns[g.pick(len(fns))], Over: over})
		}
		if g.chance(0.55) {
			ng := 1 + g.pick(2)
			for i := 0; i < ng; i++ {
				q.GroupBy = append(q.GroupBy, []string{"?x", "?y", "?z", "?e"}[g.pick(4)])
			}
		}
		return q
	}
	q.Find = []string{"?e"}
	for _, v := range []string{"?x", "?y", "?z"} {
		if g.chance(0.5) {
			q.Find = append(q.Find, v)
		}
	}
	return q
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

type confStats struct {
	queries, asOf, skipped, fresh, nonEmpty int
	paths                                   StatsSnapshot
}

func TestConformance(t *testing.T) {
	testDSN(t)
	seed := int64(envInt("TLN_PG_SEED", 20261226))
	worlds := envInt("TLN_PG_WORLDS", 80)
	perCheckpoint := envInt("TLN_PG_QUERIES", 30)
	var st confStats
	for w := 0; w < worlds; w++ {
		ws := seed + int64(w)
		t.Run(fmt.Sprintf("world-%d", ws), func(t *testing.T) {
			runWorld(t, ws, perCheckpoint, &st)
		})
		if t.Failed() {
			break
		}
	}
	t.Logf("conformance: seed=%d worlds=%d queries=%d (as-of %d, non-empty %d; pushdown %d, client-aggregate %d, fallback %d) freshness checks=%d skipped=%d (MemoryStore panics on slice ==)",
		seed, worlds, st.queries, st.asOf, st.nonEmpty, st.paths.Pushdown, st.paths.ClientAggregate, st.paths.Fallback, st.fresh, st.skipped)
}

func runWorld(t *testing.T, seed int64, perCheckpoint int, st *confStats) {
	g := &gen{r: rand.New(rand.NewSource(seed))}
	b := newBoth(t)
	ctx := context.Background()
	var stepTimes []time.Time
	steps := 12 + g.pick(20)
	checkpoints := map[int]bool{steps / 3: true, 2 * steps / 3: true, steps - 1: true}
	for step := 0; step < steps; step++ {
		b.clock.Advance(time.Second)
		stepTimes = append(stepTimes, b.clock.Now())
		snap := b.mem.Snapshot()
		switch x := g.r.Float64(); {
		case x < 0.62:
			n := 1 + g.pick(6)
			var facts []factstore.Fact
			for i := 0; i < n; i++ {
				id := 1 + g.pick(8)
				if g.chance(0.05) {
					facts = append(facts, factstore.Fact{RecordID: strconv.Itoa(id)})
					continue
				}
				attr := genAttrs[g.pick(len(genAttrs))]
				v := g.value()
				if prev, ok := snap[id][attr]; ok && sameSliceType(prev, v) {
					continue
				}
				if snap[id] == nil {
					snap[id] = map[string]any{}
				}
				snap[id][attr] = v
				facts = append(facts, factstore.Fact{RecordID: strconv.Itoa(id), Attribute: attr, Value: v})
			}
			b.assert(facts...)
		case x < 0.9:
			id := 1 + g.pick(8)
			attr := genAttrs[g.pick(len(genAttrs))]
			p := factstore.RetractPattern{RecordID: strconv.Itoa(id), Attribute: attr}
			if g.chance(0.5) {
				if cur, ok := snap[id][attr]; ok && g.chance(0.7) {
					p.Value = cur
				} else {
					p.Value = g.scalar()
				}
				if cur, ok := snap[id][attr]; ok && sameSliceType(cur, p.Value) {
					p.Value = nil
				}
			}
			b.retract(p)
		default:
			b.retract(factstore.RetractPattern{RecordID: strconv.Itoa(1 + g.pick(8))})
		}
		if !checkpoints[step] {
			continue
		}
		for i := 0; i < perCheckpoint; i++ {
			q := g.query()
			var asOf *time.Time
			if g.chance(0.3) {
				at := stepTimes[g.pick(len(stepTimes))]
				if g.chance(0.3) {
					at = at.Add(-time.Millisecond)
				}
				asOf = &at
			}
			want, ok := memQuery(b.mem, q, asOf)
			if !ok {
				st.skipped++
				continue
			}
			got, err := pgQuery(b.pg, q, asOf)
			if err != nil || !sameRows(got, want) {
				reportMismatch(t, b, q, asOf, got, want, err)
				return
			}
			st.queries++
			if len(want) > 0 && !(len(q.Aggregates) > 0 && len(q.GroupBy) == 0) {
				st.nonEmpty++
			}
			if asOf != nil {
				st.asOf++
			}
		}
	}
	ps := b.pg.Stats()
	st.paths.Pushdown += ps.Pushdown
	st.paths.Fallback += ps.Fallback
	st.paths.ClientAggregate += ps.ClientAggregate
	// Freshness: every cell either store could know about.
	for id := 0; id <= 9; id++ {
		for _, attr := range append(genAttrs, ":attr/missing", "") {
			rid := strconv.Itoa(id)
			wt, wok := b.mem.LastWritten(rid, attr)
			gt, gok := b.pg.LastWritten(rid, attr)
			if wok != gok || !wt.Equal(gt) {
				t.Fatalf("LastWritten(%s, %s): pg %v %v, mem %v %v", rid, attr, gt, gok, wt, wok)
			}
			st.fresh++
		}
	}
	_ = ctx
}

func pgQuery(s *Store, q factstore.Query, asOf *time.Time) ([][]any, error) {
	if asOf != nil {
		return s.QueryAsOf(context.Background(), q, *asOf)
	}
	return s.Query(context.Background(), q)
}

// mismatch reports whether pg and MemoryStore disagree on q (a MemoryStore
// panic counts as agreement — the case is skipped).
func mismatch(b *both, q factstore.Query, asOf *time.Time) bool {
	want, ok := memQuery(b.mem, q, asOf)
	if !ok {
		return false
	}
	got, err := pgQuery(b.pg, q, asOf)
	return err != nil || !sameRows(got, want)
}

// shrink drops clauses, branches and aggregates while the mismatch persists.
func shrink(b *both, q factstore.Query, asOf *time.Time) factstore.Query {
	for changed := true; changed; {
		changed = false
		for _, cand := range candidates(q) {
			if mismatch(b, cand, asOf) {
				q, changed = cand, true
				break
			}
		}
	}
	return q
}

func candidates(q factstore.Query) []factstore.Query {
	var out []factstore.Query
	with := func(where []factstore.Clause) factstore.Query {
		c := q
		c.Where = where
		return c
	}
	for _, w := range shrinkClauses(q.Where) {
		out = append(out, with(w))
	}
	for i := range q.Aggregates {
		c := q
		c.Aggregates = append(append([]factstore.Aggregate{}, q.Aggregates[:i]...), q.Aggregates[i+1:]...)
		if len(c.Aggregates) > 0 {
			out = append(out, c)
		}
	}
	for i := range q.GroupBy {
		c := q
		c.GroupBy = append(append([]string{}, q.GroupBy[:i]...), q.GroupBy[i+1:]...)
		out = append(out, c)
	}
	for i := 1; i < len(q.Find); i++ {
		c := q
		c.Find = append(append([]string{}, q.Find[:i]...), q.Find[i+1:]...)
		out = append(out, c)
	}
	return out
}

// shrinkClauses yields variants of cs with one clause removed or one nested
// clause list shrunk.
func shrinkClauses(cs []factstore.Clause) [][]factstore.Clause {
	var out [][]factstore.Clause
	replace := func(i int, c ...factstore.Clause) []factstore.Clause {
		n := append(append([]factstore.Clause{}, cs[:i]...), c...)
		return append(n, cs[i+1:]...)
	}
	for i, c := range cs {
		out = append(out, replace(i))
		switch cc := c.(type) {
		case *factstore.Not:
			out = append(out, replace(i, cc.Body...))
			for _, nb := range shrinkClauses(cc.Body) {
				out = append(out, replace(i, &factstore.Not{Body: nb}))
			}
		case *factstore.Or:
			for j := range cc.Branches {
				nb := append(append([][]factstore.Clause{}, cc.Branches[:j]...), cc.Branches[j+1:]...)
				out = append(out, replace(i, &factstore.Or{Branches: nb}))
				out = append(out, replace(i, cc.Branches[j]...))
				for _, sb := range shrinkClauses(cc.Branches[j]) {
					br := append([][]factstore.Clause{}, cc.Branches...)
					br[j] = sb
					out = append(out, replace(i, &factstore.Or{Branches: br}))
				}
			}
		}
	}
	return out
}

func reportMismatch(t *testing.T, b *both, q factstore.Query, asOf *time.Time, got, want [][]any, err error) {
	t.Helper()
	small := shrink(b, q, asOf)
	got, err = pgQuery(b.pg, small, asOf)
	want, _ = memQuery(b.mem, small, asOf)
	snap := b.mem.Snapshot()
	ids := make([]int, 0, len(snap))
	for id := range snap {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	var facts strings.Builder
	for _, id := range ids {
		attrs := make([]string, 0, len(snap[id]))
		for a := range snap[id] {
			attrs = append(attrs, a)
		}
		sort.Strings(attrs)
		fmt.Fprintf(&facts, "  %d:", id)
		for _, a := range attrs {
			v := snap[id][a]
			fmt.Fprintf(&facts, " %s=%T(%v)", a, v, v)
		}
		facts.WriteString("\n")
	}
	sql := ""
	if pl, terr := translate(b.pg.sh, b.pg.tenant, small, asOf, false); terr == nil {
		sql = pl.sql
	} else {
		sql = terr.Error()
	}
	when := "current"
	if asOf != nil {
		when = "as of " + asOf.Format(time.RFC3339Nano)
	}
	var logRows strings.Builder
	if rows, qerr := b.pg.Pool().Query(context.Background(), `SELECT entity, attr, op, vkind, value::text, written_at, retracted_at FROM `+b.pg.sh.factsTable()+` WHERE tenant = $1 ORDER BY id`, b.pg.tenant); qerr == nil {
		for rows.Next() {
			vals, _ := rows.Values()
			fmt.Fprintf(&logRows, "  %v\n", vals)
		}
		rows.Close()
	}
	t.Fatalf("pg differs from MemoryStore (%s)\nminimal query:\n%s\n%#v\ncurrent facts:\n%spg (err=%v):\n%smem:\n%sSQL:\n%s\nfacts log:\n%s",
		when, small.String(), small, facts.String(), err, fmtRows(got), fmtRows(want), sql, logRows.String())
}

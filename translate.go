package tlnpg

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/opentalon/tln-language/pkg/factstore"
)

// errFallback signals a query shape the SQL translation does not reproduce
// exactly; the caller evaluates it in an in-process MemoryStore instead.
type errFallback struct{ why string }

func (e *errFallback) Error() string { return "tln-pg: not pushed down: " + e.why }

func fallback(format string, args ...any) error {
	return &errFallback{why: fmt.Sprintf(format, args...)}
}

// isFallback reports whether err asks for the MemoryStore path.
func isFallback(err error) bool {
	var f *errFallback
	return errors.As(err, &f)
}

// ─── SQL builder ─────────────────────────────────────────────────────────────

// sqlb accumulates positional parameters. $1 is always the tenant; when the
// query is as-of, the instant is bound once on first use.
type sqlb struct {
	args  []any
	asOf  *time.Time
	asOfP string
}

func newSQLB(tenant string, asOf *time.Time) *sqlb {
	return &sqlb{args: []any{tenant}, asOf: asOf}
}

func (b *sqlb) arg(v any) string {
	b.args = append(b.args, v)
	return fmt.Sprintf("$%d", len(b.args))
}

func (b *sqlb) asOfArg() string {
	if b.asOfP == "" {
		b.asOfP = b.arg(*b.asOf) + "::timestamptz"
	}
	return b.asOfP
}

// live is the condition for a facts-log row aliased `a` to be a state row
// in effect: currently (not superseded or retracted) or, for an as-of query,
// at the instant.
func (b *sqlb) live(a string) string {
	if b.asOf == nil {
		return fmt.Sprintf("%[1]s.op = 'assert' AND %[1]s.retracted_at IS NULL", a)
	}
	t := b.asOfArg()
	return fmt.Sprintf("%[1]s.op = 'assert' AND %[1]s.written_at <= %[2]s AND (%[1]s.retracted_at IS NULL OR %[1]s.retracted_at > %[2]s)", a, t)
}

// relFor is a subquery of (entity, vkind, value, num, str) — the visible
// value of attribute attr for every entity that has one: the live log row,
// or else a source-view column not shadowed by the log.
func relFor(b *sqlb, sh *shared, attr string) string {
	native := fmt.Sprintf(`SELECT n.entity, n.vkind, n.value, n.num, n.str FROM %s n WHERE n.tenant = $1 AND n.attr = %s AND %s AND n.vkind <> 'hide'`,
		sh.factsTable(), b.arg(attr), b.live("n"))
	parts := []string{native}
	for _, v := range sh.views {
		if _, ok := v.attrs[attr]; ok {
			parts = append(parts, v.cellBranch(b, sh, attr))
		}
	}
	return strings.Join(parts, " UNION ALL ")
}

// allEntities is a subquery of every entity id visible to the query: those
// with a live log row (including bare-entity markers for current queries;
// MemoryStore's history snapshot has no bare entities) plus source-view rows.
func allEntities(b *sqlb, sh *shared) string {
	marker := ""
	if b.asOf != nil {
		marker = " AND n.attr <> ''"
	}
	parts := []string{fmt.Sprintf(`SELECT DISTINCT n.entity FROM %s n WHERE n.tenant = $1 AND %s AND n.vkind <> 'hide'%s`,
		sh.factsTable(), b.live("n"), marker)}
	for _, v := range sh.views {
		parts = append(parts, v.entityBranch(b, sh))
	}
	return strings.Join(parts, " UNION ")
}

// ─── Values ──────────────────────────────────────────────────────────────────

// val is a binding as SQL: expressions for its kind (NULL = unbound), numeric
// shadow (non-NULL iff numeric), string shadow (non-NULL iff string) and
// jsonb value. Literals also carry the Go value for static evaluation.
type val struct {
	vk, n, s, j  string
	isLit        bool
	lit          any
	litEnc       encoded
	maybeUnbound bool
}

func (t *translator) litVal(v any) (val, error) {
	enc, err := encodeValue(v)
	if err != nil {
		return val{}, err
	}
	out := val{isLit: true, lit: v, litEnc: enc, n: "NULL::float8", s: "NULL::text"}
	out.vk = t.b.arg(enc.kind) + "::text"
	out.j = t.b.arg(enc.json) + "::jsonb"
	if enc.num != nil {
		out.n = t.b.arg(*enc.num) + "::float8"
	}
	if enc.str != nil {
		out.s = t.b.arg(*enc.str) + "::text"
	}
	return out, nil
}

func colVal(alias string) val {
	return val{vk: alias + ".vkind", n: alias + ".num", s: alias + ".str", j: alias + ".value"}
}

// nonNil: the binding resolves to a non-nil value (MemoryStore's
// resolveTerm returns nil for unbound vars and nil-valued cells, and every
// predicate is false on a nil side).
func nonNil(v val) string {
	if v.isLit {
		return "true"
	}
	return fmt.Sprintf("(%[1]s IS NOT NULL AND %[1]s <> 'nil')", v.vk)
}

func numericLit(v val) (float64, bool) {
	if !v.isLit {
		return 0, false
	}
	return toFloat(v.lit)
}

// eq mirrors equalValues: numeric across numeric kinds (NaN unequal to
// everything), otherwise same kind and same jsonb value.
func eq(x, y val) string {
	if x.isLit && y.isLit {
		return boolSQL(equalValues(x.lit, y.lit))
	}
	if x.isLit {
		x, y = y, x
	}
	if y.isLit { // x dynamic, y literal
		if f, ok := numericLit(y); ok {
			if math.IsNaN(f) {
				return "false"
			}
			return fmt.Sprintf("COALESCE(%s = %s, false)", x.n, y.n)
		}
		if y.litEnc.kind == kindString {
			return fmt.Sprintf("COALESCE(left(%[1]s, 256) = left(%[2]s, 256) AND %[1]s = %[2]s, false)", x.s, y.s)
		}
		return fmt.Sprintf("COALESCE(%s = %s AND %s = %s, false)", x.vk, y.vk, x.j, y.j)
	}
	return fmt.Sprintf("COALESCE(CASE WHEN %[1]s IS NOT NULL AND %[2]s IS NOT NULL THEN %[1]s = %[2]s AND %[1]s <> 'NaN'::float8 ELSE %[3]s = %[4]s AND %[5]s = %[6]s END, false)",
		x.n, y.n, x.vk, y.vk, x.j, y.j)
}

func boolSQL(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

func and(parts ...string) string {
	var keep []string
	for _, p := range parts {
		switch p {
		case "true", "":
			continue
		case "false":
			return "false"
		}
		keep = append(keep, p)
	}
	switch len(keep) {
	case 0:
		return "true"
	case 1:
		return keep[0]
	}
	return "(" + strings.Join(keep, " AND ") + ")"
}

func or(parts ...string) string {
	var keep []string
	for _, p := range parts {
		switch p {
		case "false", "":
			continue
		case "true":
			return "true"
		}
		keep = append(keep, p)
	}
	switch len(keep) {
	case 0:
		return "false"
	case 1:
		return keep[0]
	}
	return "(" + strings.Join(keep, " OR ") + ")"
}

func not(p string) string {
	switch p {
	case "true":
		return "false"
	case "false":
		return "true"
	}
	return "(NOT " + p + ")"
}

// ─── Translator ──────────────────────────────────────────────────────────────

// translator compiles a Query's Where clauses to one boolean SQL condition
// per entity. MemoryStore evaluates every clause against a single entity's
// attribute map with left-to-right, first-match bindings and no
// backtracking; since an entity holds at most one value per attribute, each
// attribute is one LEFT JOIN shared by every pattern that names it, and a
// variable is the SQL expression of whatever bound it first.
type translator struct {
	b       *sqlb
	sh      *shared
	aliases map[string]string
	order   []string // attrs in alias order
	driver  string   // attr whose relation drives the FROM ("" = all entities)
	inner   map[string]bool
}

type env map[string]val

func (e env) clone() env {
	out := make(env, len(e))
	for k, v := range e {
		out[k] = v
	}
	return out
}

func (t *translator) alias(attr string) string {
	if a, ok := t.aliases[attr]; ok {
		return a
	}
	a := fmt.Sprintf("a%d", len(t.order))
	if attr == t.driver {
		a = "d"
	}
	t.aliases[attr] = a
	t.order = append(t.order, attr)
	return a
}

func (t *translator) clauses(cs []factstore.Clause, e env) (string, env, error) {
	conds := make([]string, 0, len(cs))
	for _, c := range cs {
		cond, next, err := t.clause(c, e)
		if err != nil {
			return "", nil, err
		}
		e = next
		conds = append(conds, cond)
	}
	return and(conds...), e, nil
}

func (t *translator) clause(c factstore.Clause, e env) (string, env, error) {
	switch cc := c.(type) {
	case *factstore.Pattern:
		return t.pattern(cc, e)
	case *factstore.Predicate:
		cond, err := t.predicate(cc, e)
		return cond, e, err
	case *factstore.Not:
		cond, _, err := t.clauses(cc.Body, e.clone())
		if err != nil {
			return "", nil, err
		}
		return not(cond), e, nil
	case *factstore.Or:
		return t.or(cc, e)
	case *factstore.FullText:
		return "", nil, fallback("full-text clause")
	case *factstore.RuleCall:
		return "", nil, fallback("rule call %q", cc.Name)
	case *factstore.Negation:
		return "", nil, fallback("negation clause")
	}
	return "", nil, fallback("clause %T", c)
}

func (t *translator) pattern(p *factstore.Pattern, e env) (string, env, error) {
	if p.Attribute == "" {
		return "false", e, nil
	}
	a := t.alias(p.Attribute)
	exists := a + ".vkind IS NOT NULL"
	cell := colVal(a)
	switch {
	case p.Value.IsWildcard():
		return exists, e, nil
	case p.Value.IsVar():
		old, bound := e[p.Value.Var]
		if !bound {
			e = e.clone()
			e[p.Value.Var] = cell
			return exists, e, nil
		}
		if !old.maybeUnbound {
			return and(exists, eq(old, cell)), e, nil
		}
		// Bound in some Or branches only: unify when bound, bind otherwise.
		unbound := old.vk + " IS NULL"
		e = e.clone()
		e[p.Value.Var] = caseVal([]string{unbound}, []*val{&cell}, &old)
		return and(exists, or(unbound, eq(old, cell))), e, nil
	default:
		lit, err := t.litVal(p.Value.Literal)
		if err != nil {
			return "", nil, err
		}
		return and(exists, eq(lit, cell)), e, nil
	}
}

// caseVal builds CASE WHEN conds[i] THEN vals[i] … ELSE def END per column.
// A nil val is "unbound" (all NULL).
func caseVal(conds []string, vals []*val, def *val) val {
	col := func(get func(*val) string, null string) string {
		var b strings.Builder
		b.WriteString("(CASE")
		for i, c := range conds {
			v := null
			if vals[i] != nil {
				v = get(vals[i])
			}
			fmt.Fprintf(&b, " WHEN %s THEN %s", c, v)
		}
		d := null
		if def != nil {
			d = get(def)
		}
		fmt.Fprintf(&b, " ELSE %s END)", d)
		return b.String()
	}
	return val{
		vk:           col(func(v *val) string { return v.vk }, "NULL::text"),
		n:            col(func(v *val) string { return v.n }, "NULL::float8"),
		s:            col(func(v *val) string { return v.s }, "NULL::text"),
		j:            col(func(v *val) string { return v.j }, "NULL::jsonb"),
		maybeUnbound: true,
	}
}

func (t *translator) or(o *factstore.Or, e env) (string, env, error) {
	if len(o.Branches) == 0 {
		return "false", e, nil
	}
	conds := make([]string, len(o.Branches))
	envs := make([]env, len(o.Branches))
	changed := map[string]bool{}
	for i, br := range o.Branches {
		c, be, err := t.clauses(br, e.clone())
		if err != nil {
			return "", nil, err
		}
		conds[i], envs[i] = c, be
		for k, v := range be {
			if old, ok := e[k]; !ok || !sameVal(old, v) {
				changed[k] = true
			}
		}
	}
	cond := or(conds...)
	if len(changed) == 0 {
		return cond, e, nil
	}
	// MemoryStore keeps the bindings of the first branch that matches.
	out := e.clone()
	names := make([]string, 0, len(changed))
	for k := range changed {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		vals := make([]*val, len(envs))
		for i := range envs {
			if v, ok := envs[i][k]; ok {
				vv := v
				vals[i] = &vv
			}
		}
		var def *val
		if v, ok := e[k]; ok {
			def = &v
		}
		out[k] = caseVal(conds, vals, def)
	}
	return cond, out, nil
}

func sameVal(a, b val) bool {
	return a.vk == b.vk && a.n == b.n && a.s == b.s && a.j == b.j && a.maybeUnbound == b.maybeUnbound && !a.isLit && !b.isLit
}

func (t *translator) resolve(term factstore.Term, e env) (val, bool, error) {
	if term.IsVar() {
		v, ok := e[term.Var]
		return v, ok, nil
	}
	if term.Literal == nil {
		return val{}, false, nil
	}
	v, err := t.litVal(term.Literal)
	return v, err == nil, err
}

var strOps = map[string]func(a, b string) string{
	"starts_with": func(a, b string) string { return fmt.Sprintf("starts_with(%s, %s)", a, b) },
	"ends_with":   func(a, b string) string { return fmt.Sprintf("(right(%[1]s, length(%[2]s)) = %[2]s)", a, b) },
	"contains":    func(a, b string) string { return fmt.Sprintf("(strpos(%s, %s) > 0)", a, b) },
}

func (t *translator) predicate(p *factstore.Predicate, e env) (string, error) {
	l, lok, err := t.resolve(p.Left, e)
	if err != nil {
		return "", err
	}
	r, rok, err := t.resolve(p.Right, e)
	if err != nil {
		return "", err
	}
	if !lok || !rok {
		return "false", nil
	}
	if l.isLit && r.isLit {
		return boolSQL(evalPredicate(p.Op, l.lit, r.lit)), nil
	}
	switch p.Op {
	case "==":
		return and(nonNil(l), nonNil(r), eq(l, r)), nil
	case "!=":
		return and(nonNil(l), nonNil(r), not(eq(l, r))), nil
	case "<", "<=", ">", ">=":
		for _, v := range []val{l, r} {
			if v.isLit {
				f, ok := toFloat(v.lit)
				if !ok || math.IsNaN(f) {
					return "false", nil
				}
			}
		}
		nanGuard := func(v val) string {
			if v.isLit {
				return "true"
			}
			return v.n + " <> 'NaN'::float8"
		}
		return fmt.Sprintf("COALESCE(%s, false)", and(fmt.Sprintf("%s %s %s", l.n, p.Op, r.n), nanGuard(l), nanGuard(r))), nil
	case "starts_with", "ends_with", "contains":
		f := strOps[p.Op]
		if r.isLit {
			if _, ok := r.lit.(string); !ok {
				return "false", nil
			}
		}
		if l.isLit {
			switch lv := l.lit.(type) {
			case string:
				return fmt.Sprintf("COALESCE(%s, false)", f(l.s, r.s)), nil
			case []string, []any:
				elems, _ := stringElements(lv)
				parts := make([]string, 0, len(elems))
				for _, el := range elems {
					parts = append(parts, fmt.Sprintf("COALESCE(%s, false)", f(t.b.arg(el)+"::text", r.s)))
				}
				return or(parts...), nil
			}
			return "false", nil
		}
		listScan := fmt.Sprintf("EXISTS (SELECT 1 FROM jsonb_array_elements(%s) x WHERE jsonb_typeof(x) = 'string' AND %s)", l.j, f("(x #>> '{}')", r.s))
		return fmt.Sprintf("COALESCE(CASE WHEN %s IS NOT NULL THEN %s WHEN %s IN ('[]any', '[]string') THEN (%s IS NOT NULL AND %s) ELSE false END, false)",
			l.s, f(l.s, r.s), l.vk, r.s, listScan), nil
	case "in", "not_in":
		if !r.isLit {
			return "", fallback("%s against a variable set", p.Op)
		}
		members, isList := r.lit.([]any)
		var hit string
		if isList {
			parts := make([]string, 0, len(members))
			for _, m := range members {
				if m == nil {
					continue // equalValues(non-nil, nil) is false
				}
				mv, err := t.litVal(m)
				if err != nil {
					return "", err
				}
				parts = append(parts, eq(l, mv))
			}
			hit = or(parts...)
		} else {
			hit = "false"
		}
		if p.Op == "in" {
			return and(nonNil(l), hit), nil
		}
		return and(nonNil(l), not(hit)), nil
	}
	return "false", nil
}

// ─── Plans ───────────────────────────────────────────────────────────────────

type planKind int

const (
	planRows      planKind = iota // one row per entity, Find columns
	planAgg                       // one aggregate row, computed in SQL
	planGroup                     // GROUP BY in SQL, merged in Go
	planClientAgg                 // binding rows, rolled up in Go
)

// plan is a translated query.
type plan struct {
	kind planKind
	sql  string
	args []any
	// nVals is the number of (vkind, value) column pairs leading each row
	// (Find columns, group-by columns, or client-aggregate bindings).
	nVals int
	// vars names those pairs for planClientAgg.
	vars []string
	// nanCheck: the last column flags NaN under min/max.
	nanCheck bool
}

// translate compiles q. It returns an *errFallback error when q must run on
// the MemoryStore path. clientAgg forces aggregates to roll up in Go.
func translate(sh *shared, tenant string, q factstore.Query, asOf *time.Time, clientAgg bool) (*plan, error) {
	b := newSQLB(tenant, asOf)
	t := &translator{b: b, sh: sh, aliases: map[string]string{}, inner: map[string]bool{}}
	for _, c := range q.Where {
		if p, ok := c.(*factstore.Pattern); ok && p.Attribute != "" {
			if t.driver == "" {
				t.driver = p.Attribute
			}
			t.inner[p.Attribute] = true
		}
	}
	start := env{"?e": {vk: "'float64'::text", n: "d.entity::float8", s: "NULL::text", j: "to_jsonb(d.entity)"}}
	cond, final, err := t.clauses(q.Where, start)
	if err != nil {
		return nil, err
	}

	// FROM: relations are rendered after compiling so the parameter order
	// follows the SQL text order only loosely — positional params don't care.
	var from strings.Builder
	if t.driver != "" {
		fmt.Fprintf(&from, "(%s) d", relFor(b, sh, t.driver))
		if _, ok := t.aliases[t.driver]; !ok {
			t.aliases[t.driver] = "d"
		}
	} else {
		fmt.Fprintf(&from, "(%s) d", allEntities(b, sh))
	}
	for _, attr := range t.order {
		if attr == t.driver {
			continue
		}
		join := "LEFT JOIN"
		if t.inner[attr] {
			join = "JOIN"
		}
		a := t.aliases[attr]
		fmt.Fprintf(&from, " %s (%s) %s ON %s.entity = d.entity", join, relFor(b, sh, attr), a, a)
	}

	pl := &plan{}
	var sel []string
	tail := ""
	pair := func(name string) {
		if v, ok := final[name]; ok {
			sel = append(sel, v.vk, v.j)
		} else {
			sel = append(sel, "NULL::text", "NULL::jsonb")
		}
	}
	switch {
	case len(q.Aggregates) == 0:
		pl.kind = planRows
		for _, f := range q.Find {
			pair(f)
		}
		pl.nVals = len(q.Find)
		tail = " ORDER BY d.entity"
	case clientAgg:
		pl.kind = planClientAgg
		seen := map[string]bool{}
		for _, g := range q.GroupBy {
			if !seen[g] {
				seen[g] = true
				pl.vars = append(pl.vars, g)
			}
		}
		for _, a := range q.Aggregates {
			if a.Over.Var != "" && !seen[a.Over.Var] {
				seen[a.Over.Var] = true
				pl.vars = append(pl.vars, a.Over.Var)
			}
		}
		for _, v := range pl.vars {
			pair(v)
		}
		pl.nVals = len(pl.vars)
		if len(sel) == 0 {
			sel = append(sel, "1")
		}
		tail = " ORDER BY d.entity"
	default:
		pl.kind = planAgg
		if len(q.GroupBy) > 0 {
			pl.kind = planGroup
			for _, g := range q.GroupBy {
				if v, ok := final[g]; ok {
					sel = append(sel, v.vk, "("+v.j+")::text")
				} else {
					sel = append(sel, "NULL::text", "NULL::text")
				}
			}
			pl.nVals = len(q.GroupBy)
		}
		var nanParts []string
		for _, a := range q.Aggregates {
			x, ok := final[a.Over.Var]
			if a.Over.Var == "" {
				ok = false
			}
			switch a.Fn {
			case "count":
				sel = append(sel, "count(*)::float8")
			case "sum", "total":
				if !ok {
					sel = append(sel, "0::float8")
					continue
				}
				// MemoryStore's sum starts from +0, so it never yields -0;
				// Postgres seeds with the first value. Adding +0 normalizes.
				sel = append(sel, fmt.Sprintf("(COALESCE(sum(%s ORDER BY d.entity), 0)::float8 + 0::float8)", x.n))
			case "avg":
				if !ok {
					sel = append(sel, "0::float8")
					continue
				}
				sel = append(sel, fmt.Sprintf("(CASE WHEN count(%[1]s) = 0 THEN 0::float8 ELSE (sum(%[1]s ORDER BY d.entity) + 0::float8) / count(%[1]s) END)", x.n))
			case "min", "max":
				if !ok {
					sel = append(sel, "NULL::float8")
					continue
				}
				sel = append(sel, fmt.Sprintf("%s(%s)", a.Fn, x.n))
				// NaN and -0 make MemoryStore's min/max depend on row order
				// (NaN never compares, -0 == +0 keeps whichever came first).
				nanParts = append(nanParts, fmt.Sprintf("COALESCE(bool_or(%[1]s = 'NaN'::float8 OR (%[1]s = 0 AND %[1]s::text = '-0')), false)", x.n))
			default:
				sel = append(sel, "NULL::float8")
			}
		}
		if len(nanParts) > 0 {
			pl.nanCheck = true
			sel = append(sel, "("+strings.Join(nanParts, " OR ")+")")
		}
		if pl.kind == planAgg {
			// Exactly one row, even when every column is a constant.
			tail = " GROUP BY ()"
		}
		if pl.kind == planGroup {
			var gb []string
			for _, g := range q.GroupBy {
				if v, ok := final[g]; ok {
					gb = append(gb, v.vk, v.j)
				}
			}
			if len(gb) > 0 {
				tail = " GROUP BY " + strings.Join(gb, ", ")
			}
			// No matches → no groups (an ungrouped aggregate would still
			// return one row).
			tail += " HAVING count(*) > 0"
		}
	}
	if len(sel) == 0 {
		sel = append(sel, "d.entity")
	}
	where := ""
	if cond != "true" {
		where = " WHERE " + cond
	}
	pl.sql, pl.args = compactParams("SELECT "+strings.Join(sel, ", ")+" FROM "+from.String()+where+tail, b.args)
	return pl, nil
}

var paramRE = regexp.MustCompile(`\$(\d+)`)

// compactParams renumbers $N placeholders in order of first use and drops
// arguments the SQL never references (literals are bound eagerly, and
// Postgres rejects a parameter whose type it can't infer from use). The
// generated SQL never contains '$' inside string constants.
func compactParams(sql string, args []any) (string, []any) {
	remap := map[int]int{}
	var out []any
	sql = paramRE.ReplaceAllStringFunc(sql, func(m string) string {
		n, _ := strconv.Atoi(m[1:])
		if k, ok := remap[n]; ok {
			return "$" + strconv.Itoa(k)
		}
		out = append(out, args[n-1])
		remap[n] = len(out)
		return "$" + strconv.Itoa(len(out))
	})
	return sql, out
}

// ─── Static predicate evaluation (both sides literal) ───────────────────────

// evalPredicate mirrors MemoryStore's matchPredicate for two non-nil values.
func evalPredicate(op string, left, right any) bool {
	if left == nil || right == nil {
		return false
	}
	switch op {
	case "==":
		return equalValues(left, right)
	case "!=":
		return !equalValues(left, right)
	case "<", "<=", ">", ">=":
		af, aok := toFloat(left)
		bf, bok := toFloat(right)
		if !aok || !bok {
			return false
		}
		switch op {
		case "<":
			return af < bf
		case "<=":
			return af <= bf
		case ">":
			return af > bf
		}
		return af >= bf
	case "starts_with":
		return stringPredicate(left, right, strings.HasPrefix)
	case "ends_with":
		return stringPredicate(left, right, strings.HasSuffix)
	case "contains":
		return stringPredicate(left, right, strings.Contains)
	case "in":
		return inSet(left, right)
	case "not_in":
		return !inSet(left, right)
	}
	return false
}

func inSet(value, set any) bool {
	members, ok := set.([]any)
	if !ok {
		return false
	}
	for _, m := range members {
		if equalValues(value, m) {
			return true
		}
	}
	return false
}

func stringPredicate(a, b any, op func(string, string) bool) bool {
	bs, ok := b.(string)
	if !ok {
		return false
	}
	if elems, ok := stringElements(a); ok {
		for _, e := range elems {
			if op(e, bs) {
				return true
			}
		}
		return false
	}
	as, ok := a.(string)
	return ok && op(as, bs)
}

func stringElements(v any) ([]string, bool) {
	switch list := v.(type) {
	case []string:
		return list, true
	case []any:
		out := make([]string, 0, len(list))
		for _, e := range list {
			if s, ok := e.(string); ok {
				out = append(out, s)
			}
		}
		return out, true
	}
	return nil, false
}

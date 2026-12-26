package tlnpg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/opentalon/tln-language/pkg/factstore"
)

// Query evaluates q against the tenant's current facts (and source views).
// Rows come back in MemoryStore's order: ascending entity id, or for
// aggregates the group order MemoryStore produces.
func (s *Store) Query(ctx context.Context, q factstore.Query) ([][]any, error) {
	s, err := s.scoped(ctx)
	if err != nil {
		return nil, err
	}
	return s.query(ctx, q, nil)
}

// QueryAsOf evaluates q against the state in effect at asOf: each cell's
// value at that instant, or none if it was written later or retracted by
// then. Implements factstore.TimeTraveler. As in MemoryStore, rule calls
// resolve against current state.
func (s *Store) QueryAsOf(ctx context.Context, q factstore.Query, asOf time.Time) ([][]any, error) {
	s, err := s.scoped(ctx)
	if err != nil {
		return nil, err
	}
	t := asOf.Truncate(time.Microsecond)
	return s.query(ctx, q, &t)
}

func (s *Store) query(ctx context.Context, q factstore.Query, asOf *time.Time) ([][]any, error) {
	pl, err := translate(s.sh, s.tenant, q, asOf, false)
	if isFallback(err) {
		s.sh.stats.Fallback.Add(1)
		return s.fallbackQuery(ctx, q, asOf)
	}
	if err != nil {
		return nil, err
	}
	switch pl.kind {
	case planRows:
		rows, err := s.runRows(ctx, pl)
		if err != nil {
			return nil, err
		}
		s.sh.stats.Pushdown.Add(1)
		return rows, nil
	case planAgg, planGroup:
		rows, ok, err := s.runAgg(ctx, pl)
		if err != nil {
			return nil, err
		}
		if ok {
			s.sh.stats.Pushdown.Add(1)
			return rows, nil
		}
	}
	return s.clientAggregate(ctx, q, asOf)
}

// runRows executes a planRows plan: nVals (vkind, value) pairs per row.
func (s *Store) runRows(ctx context.Context, pl *plan) ([][]any, error) {
	rows, err := s.sh.pool.Query(ctx, pl.sql, pl.args...)
	if err != nil {
		return nil, queryErr(err, pl)
	}
	defer rows.Close()
	out := [][]any{}
	kinds := make([]*string, pl.nVals)
	raws := make([][]byte, pl.nVals)
	dest := make([]any, 0, 2*pl.nVals)
	for i := 0; i < pl.nVals; i++ {
		dest = append(dest, &kinds[i], &raws[i])
	}
	if pl.nVals == 0 {
		var skip any
		dest = append(dest, &skip)
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		row := make([]any, pl.nVals)
		for i := range row {
			if kinds[i] == nil {
				continue
			}
			v, err := decodeValue(*kinds[i], raws[i])
			if err != nil {
				return nil, err
			}
			row[i] = v
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// runAgg executes a planAgg / planGroup plan. ok is false when the result
// can't be trusted to equal MemoryStore's and the caller must roll up in Go:
// NaN reached min/max (MemoryStore's result then depends on row order),
// float8 overflowed (Postgres errors where Go yields ±Inf), or two SQL groups
// render to the same %v key (MemoryStore merges those).
func (s *Store) runAgg(ctx context.Context, pl *plan) ([][]any, bool, error) {
	rows, err := s.sh.pool.Query(ctx, pl.sql, pl.args...)
	if err != nil {
		if isOverflow(err) {
			return nil, false, nil
		}
		return nil, false, queryErr(err, pl)
	}
	defer rows.Close()
	type group struct {
		key  string
		vals []any
		aggs []any
	}
	var groups []group
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return nil, false, err
		}
		g := group{}
		for i := 0; i < pl.nVals; i++ {
			k, raw := values[2*i], values[2*i+1]
			var v any
			if ks, ok := k.(string); ok {
				rawJSON, err := jsonBytes(raw)
				if err != nil {
					return nil, false, err
				}
				if v, err = decodeValue(ks, rawJSON); err != nil {
					return nil, false, err
				}
			}
			g.vals = append(g.vals, v)
		}
		rest := values[2*pl.nVals:]
		if pl.nanCheck {
			if flag, _ := rest[len(rest)-1].(bool); flag {
				return nil, false, nil
			}
			rest = rest[:len(rest)-1]
		}
		g.aggs = rest
		g.key = groupKeyString(g.vals)
		groups = append(groups, g)
	}
	if err := rows.Err(); err != nil {
		if isOverflow(err) {
			return nil, false, nil
		}
		return nil, false, queryErr(err, pl)
	}
	if pl.kind == planGroup {
		seen := map[string]bool{}
		for _, g := range groups {
			if seen[g.key] {
				return nil, false, nil
			}
			seen[g.key] = true
		}
		sort.Slice(groups, func(i, j int) bool { return groups[i].key < groups[j].key })
	}
	out := make([][]any, 0, len(groups))
	for _, g := range groups {
		row := append(append([]any{}, g.vals...), g.aggs...)
		out = append(out, row)
	}
	return out, true, nil
}

// jsonBytes normalizes a pgx-decoded jsonb column back to JSON text.
func jsonBytes(v any) ([]byte, error) {
	switch x := v.(type) {
	case nil:
		return []byte("null"), nil
	case []byte:
		return x, nil
	case string:
		return []byte(x), nil
	}
	return jsonMarshal(v)
}

func isOverflow(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "22003"
}

func queryErr(err error, pl *plan) error {
	return fmt.Errorf("tln-pg: query: %w", err)
}

// clientAggregate filters in SQL and rolls up in Go with MemoryStore's
// exact grouping and arithmetic.
func (s *Store) clientAggregate(ctx context.Context, q factstore.Query, asOf *time.Time) ([][]any, error) {
	pl, err := translate(s.sh, s.tenant, q, asOf, true)
	if err != nil {
		return nil, err
	}
	rows, err := s.runRows(ctx, pl)
	if err != nil {
		return nil, err
	}
	matches := make([]map[string]any, len(rows))
	for i, r := range rows {
		b := map[string]any{}
		for j, name := range pl.vars {
			b[name] = r[j]
		}
		matches[i] = b
	}
	// A var the query never binds is absent from MemoryStore's bindings;
	// runAggregates reads it as nil either way.
	s.sh.stats.ClientAggregate.Add(1)
	return runAggregates(matches, q.GroupBy, q.Aggregates), nil
}

// ─── MemoryStore fallback ───────────────────────────────────────────────────

// referencedAttrs lists the attributes q can touch (patterns anywhere,
// including rule bodies). all is true when a full-text clause scans every
// attribute.
func referencedAttrs(q factstore.Query) (attrs []string, all bool) {
	set := map[string]bool{}
	var walk func([]factstore.Clause)
	walk = func(cs []factstore.Clause) {
		for _, c := range cs {
			switch cc := c.(type) {
			case *factstore.Pattern:
				if cc.Attribute != "" {
					set[cc.Attribute] = true
				}
			case *factstore.Or:
				for _, br := range cc.Branches {
					walk(br)
				}
			case *factstore.Not:
				walk(cc.Body)
			case *factstore.FullText:
				if cc.Attribute != "" {
					set[cc.Attribute] = true
				} else {
					all = true
				}
			}
		}
	}
	walk(q.Where)
	for _, r := range q.Rules {
		walk(r.Body)
	}
	for a := range set {
		attrs = append(attrs, a)
	}
	sort.Strings(attrs)
	return attrs, all
}

type loadedCell struct {
	entity int64
	attr   string
	value  any
}

// loadCells reads every visible entity id and the visible cells of the
// given attributes (all of them when all is set), current or as-of.
func (s *Store) loadCells(ctx context.Context, attrs []string, all bool, asOf *time.Time) ([]int64, []loadedCell, error) {
	b := newSQLB(s.tenant, asOf)
	entSQL := allEntities(b, s.sh)
	entSQL, entArgs := compactParams(entSQL, b.args)
	ents, err := s.queryInts(ctx, entSQL, entArgs)
	if err != nil {
		return nil, nil, err
	}
	b = newSQLB(s.tenant, asOf)
	filter := ""
	if !all {
		filter = " AND n.attr = ANY(" + b.arg(attrs) + "::text[])"
	}
	parts := []string{fmt.Sprintf(`SELECT n.entity, n.attr, n.vkind, n.value FROM %s n WHERE n.tenant = $1 AND %s AND n.attr <> '' AND n.vkind <> 'hide'%s`,
		s.sh.factsTable(), b.live("n"), filter)}
	want := map[string]bool{}
	for _, a := range attrs {
		want[a] = true
	}
	for _, v := range s.sh.views {
		for _, a := range v.attrOrder {
			if all || want[a] {
				parts = append(parts, fmt.Sprintf(`SELECT entity, %s::text AS attr, vkind, value FROM (%s) x`, b.arg(a), v.cellBranch(b, s.sh, a)))
			}
		}
	}
	cellSQL, cellArgs := compactParams(joinUnionAll(parts), b.args)
	rows, err := s.sh.pool.Query(ctx, cellSQL, cellArgs...)
	if err != nil {
		return nil, nil, fmt.Errorf("tln-pg: load facts: %w", err)
	}
	defer rows.Close()
	var cells []loadedCell
	for rows.Next() {
		var (
			c    loadedCell
			kind string
			raw  []byte
		)
		if err := rows.Scan(&c.entity, &c.attr, &kind, &raw); err != nil {
			return nil, nil, err
		}
		if c.value, err = decodeValue(kind, raw); err != nil {
			return nil, nil, err
		}
		cells = append(cells, c)
	}
	return ents, cells, rows.Err()
}

func joinUnionAll(parts []string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += " UNION ALL "
		}
		out += p
	}
	return out
}

func (s *Store) queryInts(ctx context.Context, sql string, args []any) ([]int64, error) {
	rows, err := s.sh.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("tln-pg: load entities: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

func toFacts(ents []int64, cells []loadedCell) []factstore.Fact {
	facts := make([]factstore.Fact, 0, len(ents)+len(cells))
	for _, e := range ents {
		facts = append(facts, factstore.Fact{RecordID: fmt.Sprint(e)})
	}
	for _, c := range cells {
		facts = append(facts, factstore.Fact{RecordID: fmt.Sprint(c.entity), Attribute: c.attr, Value: c.value})
	}
	return facts
}

// presenceAttr is a placeholder cell that keeps an as-of entity in the
// rebuilt MemoryStore's history. No query can name it.
const presenceAttr = "\x00tln-pg/present"

// fallbackQuery answers q exactly by loading the facts it can touch into a
// fresh MemoryStore and evaluating it there.
func (s *Store) fallbackQuery(ctx context.Context, q factstore.Query, asOf *time.Time) ([][]any, error) {
	attrs, all := referencedAttrs(q)
	ms := factstore.NewMemoryStore()
	if asOf == nil {
		ents, cells, err := s.loadCells(ctx, attrs, all, nil)
		if err != nil {
			return nil, err
		}
		if err := ms.Assert(ctx, toFacts(ents, cells)); err != nil {
			return nil, err
		}
		return ms.Query(ctx, q)
	}
	pastEnts, pastCells, err := s.loadCells(ctx, attrs, all, asOf)
	if err != nil {
		return nil, err
	}
	if len(q.Rules) == 0 {
		// Without rules MemoryStore's as-of query reads only the snapshot,
		// so the snapshot alone, loaded as current state, is equivalent.
		if err := ms.Assert(ctx, toFacts(pastEnts, pastCells)); err != nil {
			return nil, err
		}
		return ms.Query(ctx, q)
	}
	// Rules resolve against current state while the clauses read the
	// snapshot: rebuild both. History at asOf holds the snapshot (plus a
	// presence cell per entity so entities with only unreferenced cells
	// survive); one nanosecond later the store is moved to current state.
	ms.SetClock(func() time.Time { return *asOf })
	has := map[int64]bool{}
	for _, c := range pastCells {
		has[c.entity] = true
	}
	past := toFacts(nil, pastCells)
	for _, e := range pastEnts {
		if !has[e] {
			past = append(past, factstore.Fact{RecordID: fmt.Sprint(e), Attribute: presenceAttr, Value: true})
		}
	}
	if err := ms.Assert(ctx, past); err != nil {
		return nil, err
	}
	curEnts, curCells, err := s.loadCells(ctx, attrs, all, nil)
	if err != nil {
		return nil, err
	}
	ms.SetClock(func() time.Time { return asOf.Add(time.Nanosecond) })
	for _, f := range past {
		if err := ms.Retract(ctx, factstore.RetractPattern{RecordID: f.RecordID, Attribute: f.Attribute}); err != nil {
			return nil, err
		}
	}
	if err := ms.Assert(ctx, toFacts(curEnts, curCells)); err != nil {
		return nil, err
	}
	return ms.QueryAsOf(ctx, q, *asOf)
}

// ─── Freshness ──────────────────────────────────────────────────────────────

// LastWritten reports when (recordID, attribute) was last asserted —
// including re-asserts of an equal value — provided the cell is currently
// set. For a cell whose value comes from a source view it is the later of
// the row's updated_at (if the view has one) and any refresh logged since.
// Implements factstore.Freshness; errors read as "unknown".
//
// On a store that takes its tenant from the run context it always reports
// "unknown": this ctx-free form cannot know which tenant is asking, and
// answering for the empty or any default tenant would leak another tenant's
// write times. tln calls [Store.LastWrittenContext] instead; "unknown" only
// makes an enrich refresh the record.
func (s *Store) LastWritten(recordID, attribute string) (time.Time, bool) {
	if s.tenantFrom != "" {
		return time.Time{}, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.sh.freshnessTimeout)
	defer cancel()
	return s.lastWritten(ctx, recordID, attribute)
}

// LastWrittenContext is [Store.LastWritten] for the tenant ctx names (or the
// fixed tenant). Implements factstore.FreshnessContext, which tln prefers.
// A missing tenant in the run context, or any error, reads as "unknown".
func (s *Store) LastWrittenContext(ctx context.Context, recordID, attribute string) (time.Time, bool) {
	sc, err := s.scoped(ctx)
	if err != nil {
		return time.Time{}, false
	}
	ctx, cancel := context.WithTimeout(ctx, s.sh.freshnessTimeout)
	defer cancel()
	return sc.lastWritten(ctx, recordID, attribute)
}

func (s *Store) lastWritten(ctx context.Context, recordID, attribute string) (time.Time, bool) {
	id, err := parseRecordID(recordID)
	if err != nil || attribute == "" {
		return time.Time{}, false
	}
	t := s.sh.factsTable()
	var (
		liveKind *string
		lastW    *time.Time
	)
	err = s.sh.pool.QueryRow(ctx, fmt.Sprintf(`
SELECT
  (SELECT vkind FROM %[1]s WHERE tenant = $1 AND entity = $2 AND attr = $3 AND op = 'assert' AND retracted_at IS NULL),
  (SELECT max(written_at) FROM %[1]s w WHERE w.tenant = $1 AND w.entity = $2 AND w.attr = $3 AND w.op IN ('assert', 'refresh') AND w.vkind <> 'hide'
     AND w.written_at >= COALESCE((SELECT max(written_at) FROM %[1]s r WHERE r.tenant = $1 AND r.entity = $2 AND r.attr = $3 AND r.op = 'retract'), '-infinity'::timestamptz))`, t),
		s.tenant, id, attribute).Scan(&liveKind, &lastW)
	if err != nil {
		return time.Time{}, false
	}
	if liveKind != nil {
		if *liveKind == kindHide || lastW == nil {
			return time.Time{}, false
		}
		return *lastW, true
	}
	// No live log row: the value, if any, comes from a source view.
	for _, v := range s.sh.views {
		if _, ok := v.attrs[attribute]; !ok {
			continue
		}
		b := newSQLB(s.tenant, nil)
		_, _, _, _, set := v.cellCols(b, attribute, "v")
		upd := "NULL::timestamptz"
		if v.hasUpdated {
			upd = "v.updated_at::timestamptz"
		}
		var u *time.Time
		vq, vargs := compactParams(fmt.Sprintf(`SELECT %s FROM %s v WHERE %s AND %s AND %s = %s`,
			upd, v.rel(), v.rowFilter(b, "v"), set, v.entityExpr("v"), b.arg(id)), b.args)
		err := s.sh.pool.QueryRow(ctx, vq, vargs...).Scan(&u)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return time.Time{}, false
		}
		switch {
		case u == nil && lastW == nil:
			return time.Time{}, false
		case u == nil:
			return *lastW, true
		case lastW == nil || u.After(*lastW):
			return *u, true
		}
		return *lastW, true
	}
	return time.Time{}, false
}

func jsonMarshal(v any) ([]byte, error) { return json.Marshal(v) }

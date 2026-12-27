package tlnpg

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/opentalon/tln-language/pkg/factstore"
)

// The facts table is a write log. Every Assert, refresh (re-assert of an
// equal value) and Retract appends a row; the only in-place change is
// stamping retracted_at on the state row an Assert or Retract supersedes,
// which turns each state row into a validity interval
// [written_at, retracted_at) for time travel. Rows with op = 'assert' are
// state rows — a value, a bare-entity marker (attr '') or a tombstone that
// hides a source-view cell or entity; op = 'refresh' and op = 'retract'
// rows are history only.

// cell is the visible state of one (entity, attribute) inside a write.
type cell struct {
	visible bool
	value   any
	native  bool // a live state row (value or hide) exists in the log
	view    bool // the visible value comes from a source view
}

// entityState is what a write needs to know about one entity.
type entityState struct {
	cells      map[string]*cell
	marker     bool // live bare-entity marker
	entityHide bool // live whole-entity tombstone over a source view row
	inView     bool // some source view has a row for this entity
	// viewAttrs are the attributes those views can supply (set or NULL);
	// removing such a cell must leave a tombstone so the view value under a
	// shadowing log row doesn't resurface.
	viewAttrs map[string]bool
}

func (e *entityState) exists() bool {
	if e.marker || (e.inView && !e.entityHide) {
		return true
	}
	for _, c := range e.cells {
		if c.visible {
			return true
		}
	}
	return false
}

func (e *entityState) visibleCells() []string {
	var out []string
	for a, c := range e.cells {
		if c.visible {
			out = append(out, a)
		}
	}
	sort.Strings(out)
	return out
}

func (e *entityState) get(attr string) *cell {
	c := e.cells[attr]
	if c == nil {
		c = &cell{}
		e.cells[attr] = c
	}
	return c
}

// parseRecordID mirrors MemoryStore: an optionally signed decimal integer.
func parseRecordID(s string) (int64, error) {
	if s == "" {
		return 0, fmt.Errorf("empty record ID")
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || strings.HasPrefix(s, "+") {
		return 0, fmt.Errorf("non-integer record ID %q", s)
	}
	return n, nil
}

// lockEntities serializes writers per (tenant, entity) for the transaction.
func (s *Store) lockEntities(ctx context.Context, tx pgx.Tx, ids []int64) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1 || ':' || e::text, 7341)) FROM (SELECT DISTINCT unnest($2::bigint[]) AS e ORDER BY 1) s`, s.tenant, ids)
	return err
}

// loadState reads the current visible state of the given entities.
func (s *Store) loadState(ctx context.Context, tx pgx.Tx, ids []int64) (map[int64]*entityState, error) {
	st := make(map[int64]*entityState, len(ids))
	for _, id := range ids {
		st[id] = &entityState{cells: map[string]*cell{}}
	}
	rows, err := tx.Query(ctx, fmt.Sprintf(`SELECT entity, attr, vkind, value FROM %s WHERE tenant = $1 AND entity = ANY($2) AND op = 'assert' AND retracted_at IS NULL`, s.sh.factsTable()), s.tenant, ids)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var (
			id         int64
			attr, kind string
			raw        []byte
		)
		if err := rows.Scan(&id, &attr, &kind, &raw); err != nil {
			rows.Close()
			return nil, err
		}
		es := st[id]
		switch {
		case attr == "" && kind == kindMarker:
			es.marker = true
		case attr == "" && kind == kindHide:
			es.entityHide = true
		case kind == kindHide:
			c := es.get(attr)
			c.native = true
		default:
			v, err := decodeValue(kind, raw)
			if err != nil {
				rows.Close()
				return nil, err
			}
			c := es.get(attr)
			c.native, c.visible, c.value = true, true, v
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, v := range s.sh.views {
		b := newSQLB(s.tenant, nil)
		idsP := b.arg(ids)
		ent := v.entityExpr("v")
		q := fmt.Sprintf(`SELECT %s FROM %s v WHERE %s AND %s = ANY(%s::bigint[])`, ent, v.rel(), v.rowFilter(b, "v"), ent, idsP)
		var parts []string
		for _, attr := range v.attrOrder {
			parts = append(parts, fmt.Sprintf(`SELECT entity, %s::text AS attr, vkind, value FROM (%s) x WHERE entity = ANY(%s::bigint[])`, b.arg(attr), v.cellBranch(b, s.sh, attr), idsP))
		}
		q, qargs := compactParams(q, b.args)
		rows, err := tx.Query(ctx, q, qargs...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return nil, err
			}
			st[id].inView = true
			if st[id].viewAttrs == nil {
				st[id].viewAttrs = map[string]bool{}
			}
			for a := range v.attrs {
				st[id].viewAttrs[a] = true
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
		cq, cargs := compactParams(strings.Join(parts, " UNION ALL "), b.args)
		rows, err = tx.Query(ctx, cq, cargs...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var (
				id         int64
				attr, kind string
				raw        []byte
			)
			if err := rows.Scan(&id, &attr, &kind, &raw); err != nil {
				rows.Close()
				return nil, err
			}
			val, err := decodeValue(kind, raw)
			if err != nil {
				rows.Close()
				return nil, err
			}
			c := st[id].get(attr)
			if !c.native { // cellBranch already excludes shadowed cells
				c.visible, c.value, c.view = true, val, true
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return st, nil
}

// writer queues log statements in order on one batch.
type writer struct {
	s     *Store
	batch *pgx.Batch
}

func (w *writer) insert(id int64, attr, op string, enc encoded, ts time.Time) {
	w.batch.Queue(fmt.Sprintf(`INSERT INTO %s (tenant, entity, attr, op, vkind, value, num, str, written_at) VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9)`, w.s.sh.factsTable()),
		w.s.tenant, id, attr, op, enc.kind, enc.json, enc.num, enc.str, ts)
}

// close stamps retracted_at on the live state row of (id, attr), if any.
func (w *writer) close(id int64, attr string, ts time.Time) {
	w.batch.Queue(fmt.Sprintf(`UPDATE %s SET retracted_at = $4 WHERE tenant = $1 AND entity = $2 AND attr = $3 AND op = 'assert' AND retracted_at IS NULL`, w.s.sh.factsTable()),
		w.s.tenant, id, attr, ts)
}

var (
	markerEnc = encoded{kind: kindMarker, json: "null"}
	hideEnc   = encoded{kind: kindHide, json: "null"}
)

// Assert writes facts in one transaction with MemoryStore semantics: one
// value per (entity, attribute), a later value replaces an earlier one, an
// equal value (numerically equal counts) is a refresh that keeps the stored
// value and only advances the write-time, and a Fact with an empty Attribute
// declares a bare entity. Facts with an empty RecordID are skipped; a
// non-integer RecordID fails the whole batch (MemoryStore applies the facts
// before the bad one — here nothing is applied). Fact.Entity is ignored: the
// tenant is the store's (fixed, or the one ctx names for `tenant_from`).
func (s *Store) Assert(ctx context.Context, facts []factstore.Fact) error {
	s, err := s.scoped(ctx)
	if err != nil {
		return err
	}
	type item struct {
		id  int64
		f   factstore.Fact
		enc encoded
	}
	var items []item
	var ids []int64
	seen := map[int64]bool{}
	for _, f := range facts {
		if f.RecordID == "" {
			continue
		}
		id, err := parseRecordID(f.RecordID)
		if err != nil {
			return fmt.Errorf("tln-pg: assert: %w", err)
		}
		var enc encoded
		if f.Attribute != "" {
			if enc, err = encodeValue(f.Value); err != nil {
				return fmt.Errorf("tln-pg: assert %s %s: %w", f.RecordID, f.Attribute, err)
			}
		}
		items = append(items, item{id: id, f: f, enc: enc})
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	if len(items) == 0 {
		return nil
	}
	return s.inTx(ctx, ids, func(tx pgx.Tx, st map[int64]*entityState, w *writer) error {
		for _, it := range items {
			es := st[it.id]
			if it.f.Attribute == "" {
				if !es.exists() {
					if es.inView && es.entityHide {
						w.close(it.id, "", s.now())
						es.entityHide = false
					} else {
						w.insert(it.id, "", "assert", markerEnc, s.now())
						es.marker = true
					}
				}
				continue
			}
			ts := s.now()
			c := es.get(it.f.Attribute)
			if c.visible && equalValues(c.value, it.f.Value) {
				w.insert(it.id, it.f.Attribute, "refresh", it.enc, ts)
				continue
			}
			if es.entityHide {
				w.close(it.id, "", ts)
				es.entityHide = false
			}
			if c.native {
				w.close(it.id, it.f.Attribute, ts)
			}
			w.insert(it.id, it.f.Attribute, "assert", it.enc, ts)
			c.native, c.visible, c.view, c.value = true, true, false, it.f.Value
		}
		return nil
	})
}

// Retract removes cells with MemoryStore semantics (see factstore.FactStore):
// an empty Attribute drops the whole entity; a nil Value drops the attribute
// whatever its value; otherwise only an equal value is dropped. Removing an
// entity's last cell drops the entity. Each removed cell is logged as an
// op = 'retract' row; a cell (or entity) backed by a source view is hidden
// by a tombstone — the source itself is never written.
func (s *Store) Retract(ctx context.Context, p factstore.RetractPattern) error {
	s, err := s.scoped(ctx)
	if err != nil {
		return err
	}
	if p.RecordID == "" {
		return fmt.Errorf("tln-pg: retract: RecordID is required")
	}
	id, err := parseRecordID(p.RecordID)
	if err != nil {
		return fmt.Errorf("tln-pg: retract: %w", err)
	}
	return s.inTx(ctx, []int64{id}, func(tx pgx.Tx, st map[int64]*entityState, w *writer) error {
		es := st[id]
		if !es.exists() {
			return nil
		}
		ts := s.now()
		remove := func(attr string) error {
			c := es.cells[attr]
			enc, err := encodeValue(c.value)
			if err != nil {
				return err
			}
			w.insert(id, attr, "retract", enc, ts)
			if c.native {
				w.close(id, attr, ts)
			}
			hide := es.viewAttrs[attr]
			if hide {
				w.insert(id, attr, "assert", hideEnc, ts)
			}
			c.visible, c.native, c.view, c.value = false, hide, false, nil
			return nil
		}
		dropEntity := func() {
			if es.marker {
				w.close(id, "", ts)
				es.marker = false
			}
			if es.inView && !es.entityHide {
				w.insert(id, "", "assert", hideEnc, ts)
				es.entityHide = true
			}
		}
		if p.Attribute == "" {
			for _, a := range es.visibleCells() {
				if err := remove(a); err != nil {
					return err
				}
			}
			dropEntity()
			return nil
		}
		c := es.cells[p.Attribute]
		if c == nil || !c.visible {
			return nil
		}
		if p.Value != nil && !equalValues(c.value, p.Value) {
			return nil
		}
		if err := remove(p.Attribute); err != nil {
			return err
		}
		if len(es.visibleCells()) == 0 {
			dropEntity()
		}
		return nil
	})
}

// inTx runs fn in a transaction holding the entity locks, with the
// entities' state loaded, then sends the queued statements.
func (s *Store) inTx(ctx context.Context, ids []int64, fn func(pgx.Tx, map[int64]*entityState, *writer) error) error {
	tx, err := s.sh.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("tln-pg: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := s.lockEntities(ctx, tx, ids); err != nil {
		return fmt.Errorf("tln-pg: lock: %w", err)
	}
	st, err := s.loadState(ctx, tx, ids)
	if err != nil {
		return fmt.Errorf("tln-pg: load state: %w", err)
	}
	w := &writer{s: s, batch: &pgx.Batch{}}
	if err := fn(tx, st, w); err != nil {
		return err
	}
	if w.batch.Len() > 0 {
		if err := tx.SendBatch(ctx, w.batch).Close(); err != nil {
			return fmt.Errorf("tln-pg: write: %w", err)
		}
	}
	return tx.Commit(ctx)
}

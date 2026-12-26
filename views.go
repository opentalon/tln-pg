package tlnpg

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
)

// View maps a read-only Postgres table or view in as a record source. Each
// row is one record (entity) of type Type:
//
//   - column `id` (smallint/integer/bigint, required) is the entity id; the
//     record's entity is id + IDOffset
//   - column `tenant` (optional) is matched against the store's tenant
//   - column `updated_at` (optional, timestamp[tz]) drives Freshness and
//     as-of visibility for the row
//   - every other column becomes attribute ":attr/<Prefix><column>"; the
//     record also gets ":record/type" = Type. A NULL column is an unset
//     attribute.
//
// tln never writes to a source. Asserts and retracts on a view-backed cell
// land in the facts log and shadow the view value (see README).
type View struct {
	Type     string // record type, e.g. "day"
	Relation string // "schema.name" or "name" (resolved on the search_path)
	Prefix   string // attribute prefix, e.g. "day." → ":attr/day.km"
	IDOffset int64  // added to id so entity ids don't collide
	// Shared marks a source with no tenant column as deliberately visible to
	// every tenant. Without it such a source is rejected, so a view that
	// forgot its tenant column can't leak one tenant's rows to another.
	Shared bool
}

type colClass int

const (
	colNumber colClass = iota
	colString
	colBool
	colTime
	colArray
	colJSON
)

type viewColumn struct {
	name  string
	udt   string
	class colClass
}

// viewSource is a validated View.
type viewSource struct {
	View
	schema, name string
	hasTenant    bool
	hasUpdated   bool
	// attrs maps a tln attribute to its column (nil column = :record/type).
	attrs map[string]*viewColumn
	// attrOrder is attrs' keys sorted, for deterministic SQL.
	attrOrder []string
}

const recordTypeAttr = ":record/type"

func (s *Store) loadView(ctx context.Context, v View) (*viewSource, error) {
	if v.Type == "" || v.Relation == "" {
		return nil, fmt.Errorf("tln-pg: view needs a type and a relation (got type %q relation %q)", v.Type, v.Relation)
	}
	schema, name := "", v.Relation
	if i := strings.LastIndexByte(v.Relation, '.'); i >= 0 {
		schema, name = v.Relation[:i], v.Relation[i+1:]
	}
	if schema == "" {
		if err := s.sh.pool.QueryRow(ctx, `SELECT current_schema()`).Scan(&schema); err != nil {
			return nil, fmt.Errorf("tln-pg: view %q: %w", v.Relation, err)
		}
	}
	rows, err := s.sh.pool.Query(ctx, `
SELECT column_name::text, udt_name::text
FROM information_schema.columns
WHERE table_schema = $1 AND table_name = $2
ORDER BY ordinal_position`, schema, name)
	if err != nil {
		return nil, fmt.Errorf("tln-pg: view %q: %w", v.Relation, err)
	}
	var cols []viewColumn
	for rows.Next() {
		var c viewColumn
		if err := rows.Scan(&c.name, &c.udt); err != nil {
			rows.Close()
			return nil, err
		}
		cols = append(cols, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("tln-pg: view %q for type %q: relation %s.%s not found (or has no columns visible to this role)", v.Relation, v.Type, schema, name)
	}
	vs := &viewSource{View: v, schema: schema, name: name, attrs: map[string]*viewColumn{recordTypeAttr: nil}}
	hasID := false
	for i := range cols {
		c := &cols[i]
		switch c.name {
		case "id":
			switch c.udt {
			case "int2", "int4", "int8":
				hasID = true
			default:
				return nil, fmt.Errorf("tln-pg: view %q: column id must be smallint, integer or bigint (is %s)", v.Relation, c.udt)
			}
			continue
		case "tenant":
			vs.hasTenant = true
			continue
		case "updated_at":
			if c.udt != "timestamptz" && c.udt != "timestamp" {
				return nil, fmt.Errorf("tln-pg: view %q: column updated_at must be timestamp or timestamptz (is %s)", v.Relation, c.udt)
			}
			vs.hasUpdated = true
			continue
		}
		c.class = classify(c.udt)
		attr := ":attr/" + v.Prefix + c.name
		if attr == recordTypeAttr {
			continue
		}
		vs.attrs[attr] = c
	}
	if !hasID {
		return nil, fmt.Errorf("tln-pg: view %q for type %q has no `id` column (columns: %s)", v.Relation, v.Type, colNames(cols))
	}
	if !vs.hasTenant && !v.Shared {
		return nil, fmt.Errorf("tln-pg: view %q for type %q has no `tenant` column, so every tenant would see all its rows; add a tenant column, or mark it shared (view.%s.shared \"true\") if that is intended", v.Relation, v.Type, v.Type)
	}
	if vs.hasTenant && v.Shared {
		return nil, fmt.Errorf("tln-pg: view %q for type %q is marked shared but has a `tenant` column; drop one of them", v.Relation, v.Type)
	}
	for a := range vs.attrs {
		vs.attrOrder = append(vs.attrOrder, a)
	}
	sort.Strings(vs.attrOrder)
	return vs, nil
}

func colNames(cols []viewColumn) string {
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.name
	}
	return strings.Join(names, ", ")
}

func classify(udt string) colClass {
	switch udt {
	case "int2", "int4", "int8", "float4", "float8", "numeric", "oid":
		return colNumber
	case "bool":
		return colBool
	case "date", "timestamp", "timestamptz":
		return colTime
	case "json", "jsonb":
		return colJSON
	}
	if strings.HasPrefix(udt, "_") {
		return colArray
	}
	return colString // text, varchar, uuid, citext, and anything else via ::text
}

func checkViewTypes(views []*viewSource) error {
	seen := map[string]bool{}
	for _, v := range views {
		k := v.schema + "." + v.name + "#" + fmt.Sprint(v.IDOffset)
		if seen[k] {
			return fmt.Errorf("tln-pg: relation %s.%s is mapped twice with the same id offset", v.schema, v.name)
		}
		seen[k] = true
	}
	return nil
}

func (v *viewSource) rel() string { return pgx.Identifier{v.schema, v.name}.Sanitize() }

// entityExpr is the entity id of a view row aliased `v`.
func (v *viewSource) entityExpr(alias string) string {
	if v.IDOffset == 0 {
		return alias + ".id"
	}
	return fmt.Sprintf("(%s.id::bigint + %d)", alias, v.IDOffset)
}

// cellCols renders (vkind, value, num, str) for one view attribute of row
// alias `v`, plus the condition under which the attribute is set.
func (v *viewSource) cellCols(b *sqlb, attr, alias string) (vkind, value, num, str, set string) {
	col := v.attrs[attr]
	if col == nil { // :record/type
		p := b.arg(v.Type)
		return "'string'", fmt.Sprintf("to_jsonb(%s::text)", p), "NULL::float8", p + "::text", "true"
	}
	c := alias + "." + pgx.Identifier{col.name}.Sanitize()
	set = c + " IS NOT NULL"
	switch col.class {
	case colNumber:
		f := c + "::float8"
		vkind = "'float64'"
		num = f
		str = "NULL::text"
		value = fmt.Sprintf(`(CASE WHEN %[1]s = 'NaN'::float8 THEN '"NaN"'::jsonb WHEN %[1]s = 'Infinity'::float8 THEN '"+Inf"'::jsonb WHEN %[1]s = '-Infinity'::float8 THEN '"-Inf"'::jsonb WHEN %[1]s::text = '-0' THEN '"-0"'::jsonb ELSE to_jsonb(%[1]s) END)`, f)
	case colBool:
		vkind, value, num, str = "'bool'", "to_jsonb("+c+")", "NULL::float8", "NULL::text"
	case colTime:
		var ts string
		switch col.udt {
		case "timestamptz":
			ts = fmt.Sprintf(`to_char(%s AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`, c)
		case "timestamp":
			ts = fmt.Sprintf(`to_char(%s, 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`, c)
		default:
			ts = fmt.Sprintf(`to_char(%s, 'YYYY-MM-DD"T00:00:00Z"')`, c)
		}
		vkind, value, num, str = "'time'", "to_jsonb("+ts+")", "NULL::float8", "NULL::text"
	case colArray:
		vkind, value, num, str = "'[]any'", "to_jsonb("+c+")", "NULL::float8", "NULL::text"
	case colJSON:
		j := c + "::jsonb"
		vkind = fmt.Sprintf(`(CASE jsonb_typeof(%[1]s) WHEN 'number' THEN 'float64' WHEN 'string' THEN 'string' WHEN 'boolean' THEN 'bool' WHEN 'array' THEN '[]any' ELSE 'json' END)`, j)
		value = j
		num = fmt.Sprintf(`(CASE WHEN jsonb_typeof(%[1]s) = 'number' THEN (%[1]s)::float8 END)`, j)
		str = fmt.Sprintf(`(CASE WHEN jsonb_typeof(%[1]s) = 'string' THEN %[1]s #>> '{}' END)`, j)
		set = fmt.Sprintf("%s IS NOT NULL AND jsonb_typeof(%s) <> 'null'", c, j)
	default:
		t := c + "::text"
		vkind, value, num, str = "'string'", "to_jsonb("+t+")", "NULL::float8", t
	}
	return
}

// rowFilter is the tenant / as-of filter for a view row aliased `alias`.
func (v *viewSource) rowFilter(b *sqlb, alias string) string {
	conds := []string{"true"}
	if v.hasTenant {
		conds = append(conds, fmt.Sprintf("%s.tenant::text = $1", alias))
	}
	if b.asOf != nil {
		if v.hasUpdated {
			conds = append(conds, fmt.Sprintf("%s.updated_at <= %s", alias, b.asOfArg()))
		}
	}
	return strings.Join(conds, " AND ")
}

// cellBranch is a SELECT of (entity, vkind, value, num, str) for one view
// attribute, excluding cells shadowed by a live log row (a later Assert or a
// Retract tombstone) for the same entity and attribute.
func (v *viewSource) cellBranch(b *sqlb, sh *shared, attr string) string {
	vk, val, num, str, set := v.cellCols(b, attr, "v")
	ent := v.entityExpr("v")
	return fmt.Sprintf(`SELECT %s AS entity, %s AS vkind, %s AS value, %s AS num, %s AS str FROM %s v WHERE %s AND %s AND NOT EXISTS (SELECT 1 FROM %s n WHERE n.tenant = $1 AND n.entity = %s AND n.attr = %s AND %s)`,
		ent, vk, val, num, str, v.rel(), v.rowFilter(b, "v"), set, sh.factsTable(), ent, b.arg(attr), b.live("n"))
}

// entityBranch is a SELECT of the view's visible entity ids. Current
// queries drop rows hidden by a whole-entity Retract tombstone (and keep a
// re-declared bare entity, as MemoryStore does). As-of queries mirror
// MemoryStore's history snapshot, which holds only entities with a live
// cell: some view cell set and not shadowed at the instant.
func (v *viewSource) entityBranch(b *sqlb, sh *shared) string {
	ent := v.entityExpr("v")
	if b.asOf == nil {
		return fmt.Sprintf(`SELECT %s AS entity FROM %s v WHERE %s AND NOT EXISTS (SELECT 1 FROM %s n WHERE n.tenant = $1 AND n.entity = %s AND n.attr = '' AND n.vkind = 'hide' AND %s)`,
			ent, v.rel(), v.rowFilter(b, "v"), sh.factsTable(), ent, b.live("n"))
	}
	var anyCell []string
	for _, attr := range v.attrOrder {
		_, _, _, _, set := v.cellCols(b, attr, "v")
		anyCell = append(anyCell, fmt.Sprintf(`(%s AND NOT EXISTS (SELECT 1 FROM %s n WHERE n.tenant = $1 AND n.entity = %s AND n.attr = %s AND %s))`,
			set, sh.factsTable(), ent, b.arg(attr), b.live("n")))
	}
	return fmt.Sprintf(`SELECT %s AS entity FROM %s v WHERE %s AND (%s)`, ent, v.rel(), v.rowFilter(b, "v"), strings.Join(anyCell, " OR "))
}

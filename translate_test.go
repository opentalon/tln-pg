package tlnpg

import (
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/opentalon/tln-language/pkg/factstore"
)

// SQL generation and value codecs — no database needed.

func testShared() *shared {
	return &shared{schema: "tln", table: "facts", decisions: "decisions"}
}

func mustTranslate(t *testing.T, q factstore.Query, asOf *time.Time) *plan {
	t.Helper()
	pl, err := translate(testShared(), "acme", q, asOf, false)
	if err != nil {
		t.Fatalf("translate %s: %v", q.String(), err)
	}
	return pl
}

func TestTranslatePatternAndPredicate(t *testing.T) {
	q := factstore.Query{Find: []string{"?e", "?km"}, Where: []factstore.Clause{
		pat(":record/type", L("vehicle")), pat(":attr/km", V("km")), pred(">", V("km"), L(20000)),
	}}
	pl := mustTranslate(t, q, nil)
	for _, want := range []string{
		`FROM (SELECT n.entity, n.vkind, n.value, n.num, n.str FROM "tln"."facts" n WHERE n.tenant = $`,
		`n.op = 'assert' AND n.retracted_at IS NULL`,
		`JOIN (SELECT`,
		`a1.num > $`,
		`left(d.str, 256) = left(`,
		`ORDER BY d.entity`,
	} {
		if !strings.Contains(pl.sql, want) {
			t.Errorf("SQL missing %q:\n%s", want, pl.sql)
		}
	}
	if strings.Contains(pl.sql, "LEFT JOIN") {
		t.Errorf("top-level patterns should inner-join:\n%s", pl.sql)
	}
	if pl.kind != planRows || pl.nVals != 2 {
		t.Errorf("plan kind %v nVals %d", pl.kind, pl.nVals)
	}
	// Every placeholder is used and numbered densely.
	for i := range pl.args {
		if !paramUsed(pl.sql, i+1) {
			t.Errorf("$%d unused in\n%s", i+1, pl.sql)
		}
	}
	if pl.args[0] != "acme" && !strings.Contains(pl.sql, "n.tenant = $") {
		t.Fatal("tenant not bound")
	}
}

func paramUsed(sql string, n int) bool {
	for _, m := range paramRE.FindAllString(sql, -1) {
		if m == "$"+strconv.Itoa(n) {
			return true
		}
	}
	return false
}

func TestTranslateNotOrAndAsOf(t *testing.T) {
	asOf := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	q := factstore.Query{Find: []string{"?e", "?x"}, Where: []factstore.Clause{
		&factstore.Not{Body: []factstore.Clause{pat(":attr/deleted", L(true))}},
		&factstore.Or{Branches: [][]factstore.Clause{{pat(":attr/a", V("x"))}, {pat(":attr/b", V("x"))}}},
	}}
	pl := mustTranslate(t, q, &asOf)
	for _, want := range []string{
		"SELECT DISTINCT n.entity", // no top-level pattern: drive from all entities
		"LEFT JOIN",
		"(NOT ",
		"CASE WHEN",
		"n.written_at <= $",
		"n.retracted_at > $",
		"n.attr <> ''", // as-of snapshots have no bare entities
	} {
		if !strings.Contains(pl.sql, want) {
			t.Errorf("SQL missing %q:\n%s", want, pl.sql)
		}
	}
}

func TestTranslateAggregates(t *testing.T) {
	where := []factstore.Clause{pat(":record/type", L("usage")), pat(":attr/amount", V("a")), pat(":attr/depot", V("d"))}
	aggs := []factstore.Aggregate{{Fn: "count", Over: V("e")}, {Fn: "sum", Over: V("a")}, {Fn: "avg", Over: V("a")}, {Fn: "max", Over: V("a")}}
	pl := mustTranslate(t, factstore.Query{Where: where, Aggregates: aggs}, nil)
	if pl.kind != planAgg || !pl.nanCheck || !strings.Contains(pl.sql, "GROUP BY ()") || !strings.Contains(pl.sql, "ORDER BY d.entity)") {
		t.Errorf("agg plan %v nan=%v:\n%s", pl.kind, pl.nanCheck, pl.sql)
	}
	pl = mustTranslate(t, factstore.Query{Where: where, Aggregates: aggs, GroupBy: []string{"?d"}}, nil)
	if pl.kind != planGroup || !strings.Contains(pl.sql, "GROUP BY a2.vkind, a2.value HAVING count(*) > 0") {
		t.Errorf("group plan %v:\n%s", pl.kind, pl.sql)
	}
	pl, err := translate(testShared(), "acme", factstore.Query{Where: where, Aggregates: aggs, GroupBy: []string{"?d"}}, nil, true)
	if err != nil || pl.kind != planClientAgg || !reflect.DeepEqual(pl.vars, []string{"?d", "?e", "?a"}) {
		t.Errorf("client plan %v %v %v", err, pl.kind, pl.vars)
	}
}

func TestTranslateFallbacks(t *testing.T) {
	for name, c := range map[string]factstore.Clause{
		"rule call": &factstore.RuleCall{Name: "r", Args: []factstore.Term{V("e")}},
		"full text": &factstore.FullText{Entity: V("e"), Query: "x"},
		"negation":  &factstore.Negation{Name: "r"},
		"in var":    pred("in", V("e"), V("s")),
		"nested":    &factstore.Not{Body: []factstore.Clause{&factstore.Or{Branches: [][]factstore.Clause{{&factstore.FullText{Query: "x"}}}}}},
	} {
		_, err := translate(testShared(), "acme", factstore.Query{Find: []string{"?e"}, Where: []factstore.Clause{pat(":attr/s", V("s")), c}}, nil, false)
		if !isFallback(err) {
			t.Errorf("%s: err = %v, want fallback", name, err)
		}
	}
}

func TestTranslateStaticFolding(t *testing.T) {
	cases := []struct {
		c    factstore.Clause
		want string // condition expected in WHERE ("" = no WHERE)
	}{
		{pred("<", L(1), L(2)), ""},
		{pred("<", V("unbound"), L(2)), ") d WHERE false"},
		{pred("<", V("e"), L("x")), ") d WHERE false"},
		{pred("<", V("e"), L(math.NaN())), ") d WHERE false"},
		{pred("bogus", V("e"), L(1)), ") d WHERE false"},
		{pat("", V("x")), ") d WHERE false"},
		{&factstore.Or{}, ") d WHERE false"},
	}
	for _, c := range cases {
		pl := mustTranslate(t, factstore.Query{Find: []string{"?e"}, Where: []factstore.Clause{c.c}}, nil)
		has := strings.Contains(pl.sql, ") d WHERE ")
		if c.want == "" && has || c.want != "" && !strings.Contains(pl.sql, c.want) {
			t.Errorf("%#v: SQL\n%s\nwant %q", c.c, pl.sql, c.want)
		}
	}
}

func TestCompactParams(t *testing.T) {
	sql, args := compactParams("SELECT $3, $1, $3 WHERE $5", []any{"t", "unused", "c", "unused", "e"})
	if sql != "SELECT $1, $2, $1 WHERE $3" || !reflect.DeepEqual(args, []any{"c", "t", "e"}) {
		t.Fatalf("%s %v", sql, args)
	}
}

func TestValueRoundTrip(t *testing.T) {
	for _, v := range []any{
		nil, "", "über", true, false, 0.0, -1.5, math.MaxFloat64, math.Inf(1), math.Inf(-1), math.Copysign(0, -1),
		float32(1.25), 7, int32(-3), int64(1 << 62), []string{"a", "b"}, []string{},
		[]any{"a", 1.0, true, nil, 5, int64(9), math.NaN(), []any{"x", 2}, map[string]any{"k": "v"}},
		time.Date(2025, 3, 4, 5, 6, 7, 890, time.UTC),
		map[string]any{"k": 1.0},
	} {
		enc, err := encodeValue(v)
		if err != nil {
			t.Fatalf("%#v: %v", v, err)
		}
		got, err := decodeValue(enc.kind, []byte(enc.json))
		if err != nil {
			t.Fatalf("%#v (%s %s): %v", v, enc.kind, enc.json, err)
		}
		if !sameValue(got, v) && !reflect.DeepEqual(got, v) {
			t.Errorf("round trip %T(%#v) → %s %s → %T(%#v)", v, v, enc.kind, enc.json, got, got)
		}
	}
	nan, _ := encodeValue(math.NaN())
	if nan.json != `"NaN"` || nan.num == nil || !math.IsNaN(*nan.num) {
		t.Errorf("NaN encoding %+v", nan)
	}
}

func TestEqualValuesMirrorsMemoryStore(t *testing.T) {
	cases := []struct {
		a, b any
		want bool
	}{
		{5, 5.0, true}, {int64(5), float32(5), true}, {"5", 5, false}, {nil, nil, true}, {nil, 0, false},
		{true, true, true}, {math.NaN(), math.NaN(), false}, {[]any{"a"}, []any{"a"}, true}, {[]string{"a"}, []any{"a"}, false},
	}
	for _, c := range cases {
		if got := equalValues(c.a, c.b); got != c.want {
			t.Errorf("equalValues(%#v, %#v) = %v", c.a, c.b, got)
		}
	}
}

func TestParseRecordID(t *testing.T) {
	for in, want := range map[string]int64{"0": 0, "42": 42, "-7": -7, "007": 7} {
		if got, err := parseRecordID(in); err != nil || got != want {
			t.Errorf("%q → %d %v", in, got, err)
		}
	}
	for _, in := range []string{"", "+1", "abc", "1.5", "99999999999999999999"} {
		if _, err := parseRecordID(in); err == nil {
			t.Errorf("%q should fail", in)
		}
	}
}

func TestFactoryConfig(t *testing.T) {
	opts, dsn, err := optionsFromConfig("pg", map[string]string{
		"dsn": "postgres://x", "tenant": "acme", "migrate": "true", "schema": "s", "table": "t", "decisions": "d",
		"view.day": "public.tln_days", "view.day.prefix": "day.", "view.day.offset": "1000000", "view.call": "calls", "view.call.shared": "true",
	})
	if err != nil || dsn != "postgres://x" {
		t.Fatalf("%v %q", err, dsn)
	}
	var c config
	for _, o := range opts {
		o(&c)
	}
	want := []View{{Type: "call", Relation: "calls", Shared: true}, {Type: "day", Relation: "public.tln_days", Prefix: "day.", IDOffset: 1000000}}
	if c.tenant != "acme" || !c.migrate || c.schema != "s" || c.table != "t" || c.decisions != "d" || !reflect.DeepEqual(c.views, want) {
		t.Fatalf("config %+v", c)
	}
	for _, bad := range []map[string]string{
		{},
		{"dsn": "x", "migrate": "maybe"},
		{"dsn": "x", "bogus": "1"},
		{"dsn": "x", "view.day.offset": "1"},
		{"dsn": "x", "view.day": "t", "view.day.offset": "one"},
		{"dsn": "x", "view.day": "t", "view.day.shared": "yes please"},
	} {
		if _, _, err := optionsFromConfig("pg", bad); err == nil {
			t.Errorf("config %v should fail", bad)
		}
	}
}

package tlnpg

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"time"
)

// Value kinds stored in the vkind column. A kind records the Go type a value
// was asserted with, so a value read back from Postgres is the same Go type
// MemoryStore would hand back (int stays int, float64 stays float64, …).
const (
	kindFloat64 = "float64"
	kindString  = "string"
	kindBool    = "bool"
	kindNil     = "nil"
	kindList    = "[]any"
	kindStrList = "[]string"
	kindTime    = "time"
	kindJSON    = "json"
	// kindMarker is a bare-entity row (attr ''): the entity exists with no
	// attributes, as after Assert of a Fact with an empty Attribute.
	kindMarker = "marker"
	// kindHide is a tombstone that hides a source-view cell (or, on attr '',
	// a whole source-view entity) after a Retract. Never returned as a value.
	kindHide = "hide"
)

// numericKinds are the Go numeric types MemoryStore's toFloat accepts.
var numericKinds = map[string]bool{
	"float64": true, "float32": true, "int": true, "int32": true, "int64": true,
}

// encoded is a value ready for the facts table: its kind, its jsonb text, and
// the typed shadow columns (num for numerics, str for strings) the SQL
// translation compares on.
type encoded struct {
	kind string
	json string
	num  *float64
	str  *string
}

// encodeValue maps a Go value to its stored form. Numerics keep their exact
// Go type in kind; non-finite floats and negative zero are stored as JSON
// strings (jsonb has no NaN/Inf, and numeric drops the sign of zero) while
// the num column keeps the IEEE value.
func encodeValue(v any) (encoded, error) {
	switch x := v.(type) {
	case nil:
		return encoded{kind: kindNil, json: "null"}, nil
	case string:
		b, err := json.Marshal(x)
		if err != nil {
			return encoded{}, err
		}
		s := x
		return encoded{kind: kindString, json: string(b), str: &s}, nil
	case bool:
		return encoded{kind: kindBool, json: strconv.FormatBool(x)}, nil
	case float64:
		f := x
		return encoded{kind: kindFloat64, json: floatJSON(x), num: &f}, nil
	case float32:
		f := float64(x)
		return encoded{kind: "float32", json: floatJSON(f), num: &f}, nil
	case int:
		f := float64(x)
		return encoded{kind: "int", json: strconv.FormatInt(int64(x), 10), num: &f}, nil
	case int32:
		f := float64(x)
		return encoded{kind: "int32", json: strconv.FormatInt(int64(x), 10), num: &f}, nil
	case int64:
		f := float64(x)
		return encoded{kind: "int64", json: strconv.FormatInt(x, 10), num: &f}, nil
	case []string:
		b, err := json.Marshal(x)
		if err != nil {
			return encoded{}, err
		}
		if x == nil {
			b = []byte("[]")
		}
		return encoded{kind: kindStrList, json: string(b)}, nil
	case []any:
		b, err := encodeList(x)
		if err != nil {
			return encoded{}, err
		}
		return encoded{kind: kindList, json: string(b)}, nil
	case time.Time:
		b, _ := json.Marshal(x.UTC().Format(time.RFC3339Nano))
		return encoded{kind: kindTime, json: string(b)}, nil
	}
	// Other Go types (int8, uint, maps, structs, …) are opaque to
	// MemoryStore's comparisons; store their JSON form.
	b, err := json.Marshal(v)
	if err != nil {
		return encoded{}, fmt.Errorf("tln-pg: value of type %T is not storable: %w", v, err)
	}
	return encoded{kind: kindJSON, json: string(b)}, nil
}

// floatJSON renders a float64 as jsonb text: a JSON number when finite and
// not negative zero, else a JSON string ("NaN", "+Inf", "-Inf", "-0").
func floatJSON(f float64) string {
	switch {
	case math.IsNaN(f):
		return `"NaN"`
	case math.IsInf(f, 1):
		return `"+Inf"`
	case math.IsInf(f, -1):
		return `"-Inf"`
	case f == 0 && math.Signbit(f):
		return `"-0"`
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

func parseFloatJSON(raw json.RawMessage) (float64, error) {
	var s string
	if len(raw) > 0 && raw[0] == '"' {
		if err := json.Unmarshal(raw, &s); err != nil {
			return 0, err
		}
		switch s {
		case "NaN":
			return math.NaN(), nil
		case "+Inf":
			return math.Inf(1), nil
		case "-Inf":
			return math.Inf(-1), nil
		case "-0":
			return math.Copysign(0, -1), nil
		}
		return strconv.ParseFloat(s, 64)
	}
	return strconv.ParseFloat(string(bytes.TrimSpace(raw)), 64)
}

// encodeList renders a []any. Elements that are plain JSON (string, bool,
// nil, finite float64, nested []any of those) are written natively so SQL can
// inspect them; any other element is wrapped as {"$t": kind, "$v": json} so it
// decodes back to the same Go type.
func encodeList(xs []any) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('[')
	for i, e := range xs {
		if i > 0 {
			buf.WriteByte(',')
		}
		switch x := e.(type) {
		case nil, string, bool:
			b, err := json.Marshal(x)
			if err != nil {
				return nil, err
			}
			buf.Write(b)
			continue
		case float64:
			if !math.IsNaN(x) && !math.IsInf(x, 0) && !(x == 0 && math.Signbit(x)) {
				buf.WriteString(floatJSON(x))
				continue
			}
		case []any:
			b, err := encodeList(x)
			if err != nil {
				return nil, err
			}
			buf.Write(b)
			continue
		}
		enc, err := encodeValue(e)
		if err != nil {
			return nil, err
		}
		kb, _ := json.Marshal(enc.kind)
		buf.WriteString(`{"$t":`)
		buf.Write(kb)
		buf.WriteString(`,"$v":`)
		buf.WriteString(enc.json)
		buf.WriteByte('}')
	}
	buf.WriteByte(']')
	return buf.Bytes(), nil
}

// decodeValue is the inverse of encodeValue.
func decodeValue(kind string, raw []byte) (any, error) {
	switch kind {
	case kindNil, kindMarker, kindHide, "":
		return nil, nil
	case kindString:
		var s string
		err := json.Unmarshal(raw, &s)
		return s, err
	case kindBool:
		var b bool
		err := json.Unmarshal(raw, &b)
		return b, err
	case kindFloat64:
		return parseFloatJSON(raw)
	case "float32":
		f, err := parseFloatJSON(raw)
		return float32(f), err
	case "int":
		n, err := strconv.ParseInt(string(bytes.TrimSpace(raw)), 10, 64)
		return int(n), err
	case "int32":
		n, err := strconv.ParseInt(string(bytes.TrimSpace(raw)), 10, 32)
		return int32(n), err
	case "int64":
		return strconv.ParseInt(string(bytes.TrimSpace(raw)), 10, 64)
	case kindStrList:
		var out []string
		if err := json.Unmarshal(raw, &out); err != nil {
			return nil, err
		}
		if out == nil {
			out = []string{}
		}
		return out, nil
	case kindList:
		var elems []json.RawMessage
		if err := json.Unmarshal(raw, &elems); err != nil {
			return nil, err
		}
		out := make([]any, len(elems))
		for i, e := range elems {
			v, err := decodeElement(e)
			if err != nil {
				return nil, err
			}
			out[i] = v
		}
		return out, nil
	case kindTime:
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return nil, err
		}
		return time.Parse(time.RFC3339Nano, s)
	case kindJSON:
		var v any
		err := json.Unmarshal(raw, &v)
		return v, err
	}
	return nil, fmt.Errorf("tln-pg: unknown value kind %q", kind)
}

// decodeElement decodes one []any element: tagged objects back to their Go
// type, nested arrays recursively, everything else as plain JSON.
func decodeElement(raw json.RawMessage) (any, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return nil, nil
	}
	switch raw[0] {
	case '[':
		return decodeValue(kindList, raw)
	case '{':
		var tagged struct {
			T *string         `json:"$t"`
			V json.RawMessage `json:"$v"`
		}
		if err := json.Unmarshal(raw, &tagged); err == nil && tagged.T != nil {
			return decodeValue(*tagged.T, tagged.V)
		}
	}
	var v any
	err := json.Unmarshal(raw, &v)
	return v, err
}

// ─── MemoryStore comparison semantics, mirrored ─────────────────────────────

// toFloat mirrors MemoryStore: only float64/float32/int/int32/int64 are numbers.
func toFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	}
	return 0, false
}

// equalValues mirrors MemoryStore's equality: numeric across Go numeric
// types, otherwise Go ==. Where MemoryStore's == would panic (two slices or
// two maps), this compares deeply instead.
func equalValues(a, b any) bool {
	if af, aok := toFloat(a); aok {
		if bf, bok := toFloat(b); bok {
			return af == bf
		}
	}
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb {
		return false
	}
	if !ta.Comparable() {
		return reflect.DeepEqual(a, b)
	}
	return a == b
}

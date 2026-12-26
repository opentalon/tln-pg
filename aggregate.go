package tlnpg

import (
	"fmt"
	"sort"
	"strings"

	"github.com/opentalon/tln-language/pkg/factstore"
)

// runAggregates mirrors MemoryStore's roll-up exactly: groups keyed by the
// %v rendering of their group-by values joined with "|", visited in byte
// order of that key, each row [group values…, aggregates…]; with no GroupBy
// a single row even over zero matches. Used when SQL can't reproduce it.
func runAggregates(matches []map[string]any, groupBy []string, aggs []factstore.Aggregate) [][]any {
	if len(groupBy) == 0 {
		row := make([]any, len(aggs))
		for i, a := range aggs {
			row[i] = computeAggregate(a, matches)
		}
		return [][]any{row}
	}
	type bucket struct {
		key     []any
		members []map[string]any
	}
	buckets := map[string]*bucket{}
	var order []string
	for _, b := range matches {
		key := make([]any, len(groupBy))
		for i, v := range groupBy {
			key[i] = b[v]
		}
		k := groupKeyString(key)
		if _, ok := buckets[k]; !ok {
			buckets[k] = &bucket{key: key}
			order = append(order, k)
		}
		buckets[k].members = append(buckets[k].members, b)
	}
	sort.Strings(order)
	rows := make([][]any, 0, len(order))
	for _, k := range order {
		bk := buckets[k]
		row := make([]any, 0, len(groupBy)+len(aggs))
		row = append(row, bk.key...)
		for _, a := range aggs {
			row = append(row, computeAggregate(a, bk.members))
		}
		rows = append(rows, row)
	}
	return rows
}

func computeAggregate(a factstore.Aggregate, members []map[string]any) any {
	switch a.Fn {
	case "count":
		return float64(len(members))
	case "sum", "total":
		s, _ := sumOver(a.Over, members)
		return s
	case "avg":
		s, n := sumOver(a.Over, members)
		if n == 0 {
			return float64(0)
		}
		return s / float64(n)
	case "min":
		return extremum(a.Over, members, func(f, best float64) bool { return f < best })
	case "max":
		return extremum(a.Over, members, func(f, best float64) bool { return f > best })
	}
	return nil
}

func sumOver(t factstore.Term, members []map[string]any) (float64, int) {
	if t.Var == "" {
		return 0, 0
	}
	var sum float64
	n := 0
	for _, b := range members {
		if f, ok := toFloat(b[t.Var]); ok {
			sum += f
			n++
		}
	}
	return sum, n
}

func extremum(t factstore.Term, members []map[string]any, better func(f, best float64) bool) any {
	if t.Var == "" {
		return nil
	}
	var best float64
	seen := false
	for _, b := range members {
		f, ok := toFloat(b[t.Var])
		if !ok {
			continue
		}
		if !seen || better(f, best) {
			best = f
			seen = true
		}
	}
	if !seen {
		return nil
	}
	return best
}

func groupKeyString(key []any) string {
	var b strings.Builder
	for i, v := range key {
		if i > 0 {
			b.WriteByte('|')
		}
		fmt.Fprintf(&b, "%v", v)
	}
	return b.String()
}

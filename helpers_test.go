package tlnpg

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/opentalon/tln-language/pkg/factstore"
)

// testDSN returns TLN_PG_TEST_DSN or skips the test.
func testDSN(t testing.TB) string {
	t.Helper()
	dsn := os.Getenv("TLN_PG_TEST_DSN")
	if dsn == "" {
		t.Skip("TLN_PG_TEST_DSN not set; run scripts/test-pg.sh (or export a DSN) for the Postgres integration tests")
	}
	return dsn
}

var (
	adminOnce sync.Once
	adminPool *pgxpool.Pool
	adminErr  error
)

// admin is a shared pool for test setup (schemas, source tables).
func admin(t testing.TB) *pgxpool.Pool {
	t.Helper()
	dsn := testDSN(t)
	adminOnce.Do(func() {
		adminPool, adminErr = pgxpool.New(context.Background(), dsn)
	})
	if adminErr != nil {
		t.Fatalf("connect: %v", adminErr)
	}
	return adminPool
}

func exec(t testing.TB, sql string, args ...any) {
	t.Helper()
	if _, err := admin(t).Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

// testSchema creates a unique schema dropped when the test ends.
func testSchema(t testing.TB) string {
	t.Helper()
	var b [6]byte
	_, _ = rand.Read(b[:])
	schema := "tlnpg_" + hex.EncodeToString(b[:])
	exec(t, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize())
	t.Cleanup(func() {
		_, _ = admin(t).Exec(context.Background(), "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
	})
	return schema
}

// testClock is a manually advanced clock shared by a pg store and the
// MemoryStore it is compared with.
type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *testClock {
	return &testClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
	return c.t
}

func (c *testClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

// newTestStore opens a migrated store in a fresh schema.
func newTestStore(t testing.TB, opts ...Option) (*Store, string) {
	t.Helper()
	dsn := testDSN(t)
	schema := testSchema(t)
	all := append([]Option{WithTable(schema, "facts"), WithMigrate(true)}, opts...)
	s, err := New(context.Background(), dsn, all...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(s.Close)
	return s, schema
}

// sameRows compares query results exactly (types included), treating NaN
// as equal to NaN.
func sameRows(a, b [][]any) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if len(a[i]) != len(b[i]) {
			return false
		}
		for j := range a[i] {
			if !sameValue(a[i][j], b[i][j]) {
				return false
			}
		}
	}
	return true
}

func sameValue(a, b any) bool {
	if fa, ok := a.(float64); ok {
		fb, ok := b.(float64)
		if !ok {
			return false
		}
		if math.IsNaN(fa) || math.IsNaN(fb) {
			return math.IsNaN(fa) && math.IsNaN(fb)
		}
		return fa == fb && math.Signbit(fa) == math.Signbit(fb)
	}
	if la, ok := a.([]any); ok {
		lb, ok := b.([]any)
		if !ok || len(la) != len(lb) {
			return false
		}
		for i := range la {
			if !sameValue(la[i], lb[i]) {
				return false
			}
		}
		return true
	}
	if ta, ok := a.(time.Time); ok {
		tb, ok := b.(time.Time)
		return ok && ta.Equal(tb)
	}
	return reflect.DeepEqual(a, b)
}

func fmtRows(rows [][]any) string {
	var b strings.Builder
	for _, r := range rows {
		b.WriteString("  [")
		for i, v := range r {
			if i > 0 {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "%T(%v)", v, v)
		}
		b.WriteString("]\n")
	}
	if len(rows) == 0 {
		b.WriteString("  (no rows)\n")
	}
	return b.String()
}

// memQuery runs q on a MemoryStore, reporting a panic (MemoryStore's ==
// panics on two slices) as ok=false.
func memQuery(ms *factstore.MemoryStore, q factstore.Query, asOf *time.Time) (rows [][]any, ok bool) {
	defer func() {
		if r := recover(); r != nil {
			ok = false
		}
	}()
	var err error
	if asOf != nil {
		rows, err = ms.QueryAsOf(context.Background(), q, *asOf)
	} else {
		rows, err = ms.Query(context.Background(), q)
	}
	return rows, err == nil
}

func mustAssert(t testing.TB, s factstore.FactStore, facts ...factstore.Fact) {
	t.Helper()
	if err := s.Assert(context.Background(), facts); err != nil {
		t.Fatalf("Assert: %v", err)
	}
}

func mustQuery(t testing.TB, s factstore.FactStore, q factstore.Query) [][]any {
	t.Helper()
	rows, err := s.Query(context.Background(), q)
	if err != nil {
		t.Fatalf("Query %s: %v", q.String(), err)
	}
	return rows
}

func f(id int, attr string, v any) factstore.Fact {
	return factstore.Fact{RecordID: fmt.Sprint(id), Attribute: attr, Value: v}
}

func pat(attr string, v factstore.Term) *factstore.Pattern {
	return &factstore.Pattern{Entity: factstore.Var("e"), Attribute: attr, Value: v}
}

func pred(op string, l, r factstore.Term) *factstore.Predicate {
	return &factstore.Predicate{Op: op, Left: l, Right: r}
}

var (
	V = factstore.Var
	L = factstore.Lit
)

package tlnpg

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/opentalon/tln-language/pkg/tln"
)

// TestReadmeProgramsCompile keeps the README's tln examples valid.
func TestReadmeProgramsCompile(t *testing.T) {
	src, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	blocks := strings.Split(string(src), "```tln\n")[1:]
	n := 0
	for _, b := range blocks {
		code := b[:strings.Index(b, "```")]
		if strings.Contains(code, "store pg") {
			checkReadmeStoreConfig(t, code)
			continue
		}
		if strings.Contains(code, "plugin \"pg\"") {
			continue
		}
		n++
		if _, err := tln.Compile(code); err != nil {
			t.Errorf("README program does not compile: %v\n%s", err, code)
		}
	}
	if n < 2 {
		t.Fatalf("found %d programs in README", n)
	}
}

// checkReadmeStoreConfig loads a README config/store.tln block the way a
// bundle does and runs it through the plugin's config parser.
func checkReadmeStoreConfig(t *testing.T, code string) {
	t.Helper()
	t.Setenv("TLN_PG_DSN", "postgres://readme")
	path := filepath.Join(t.TempDir(), "store.tln")
	if err := os.WriteFile(path, []byte(code), 0o600); err != nil {
		t.Fatal(err)
	}
	spec, ok, err := tln.LoadStoreConfig(path)
	if err != nil || !ok {
		t.Fatalf("README store config does not load (ok=%v): %v\n%s", ok, err, code)
	}
	if _, _, err := optionsFromConfig(spec.Name, spec.Config); err != nil {
		t.Errorf("README store config is rejected: %v\n%s", err, code)
	}
}

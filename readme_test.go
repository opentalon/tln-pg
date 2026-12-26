package tlnpg

import (
	"os"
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
		if strings.Contains(code, "store pg") || strings.Contains(code, "plugin \"pg\"") {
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

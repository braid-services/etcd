package procetcd_test

import (
	"bytes"
	"os"
	"strings"
	"testing"

	procetcd "braid.services/etcd"
)

// README.md's program is readme_test.go, as an application would write it,
// Example its main: so it builds, and run, all of it but main, prints what
// README.md says, against an etcd of the test's own.
func TestReadme(t *testing.T) {
	t.Parallel()
	readme, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	crlf := strings.NewReplacer("\r\n", "\n")
	_, block, ok := strings.Cut(crlf.Replace(string(readme)), "```go\npackage main\n")
	if !ok {
		t.Fatal("README.md has no Go block of package main")
	}
	block, _, ok = strings.Cut(block, "```\n")
	if !ok {
		t.Fatal("README.md's Go block of package main does not end")
	}
	self, err := os.ReadFile("readme_test.go")
	if err != nil {
		t.Fatal(err)
	}
	want := strings.NewReplacer(
		"package procetcd_test\n", "",
		"func Example() {", "func main() {",
	).Replace(crlf.Replace(string(self)))
	if block != want {
		t.Fatalf("README.md's program is not readme_test.go's; it should read:\n%s", want)
	}
	var printed []string
	if _, rest, ok := strings.Cut(block, "\t// It prints:\n"); ok {
		for line := range strings.Lines(rest) {
			text, ok := strings.CutPrefix(line, "\t// ")
			if !ok {
				break
			}
			printed = append(printed, strings.TrimSuffix(text, "\n"))
		}
	}
	var out bytes.Buffer
	if err := run(t.Context(), procetcd.StartEtcd(t), &out); err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSuffix(out.String(), "\n"); len(printed) == 0 || got != strings.Join(printed, "\n") {
		t.Fatalf("the program printed:\n%s\nREADME.md says it prints:\n%s", got, strings.Join(printed, "\n"))
	}
}

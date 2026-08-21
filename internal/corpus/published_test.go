package corpus_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/kelimira/quell/internal/corpus"
)

// Counts published in the documentation must match what the repository actually
// contains.
//
// This exists because of a measured result, not a principle. An audit recomputed
// 89 published figures and found 12 wrong -- and SEVEN OF THOSE TWELVE had been
// correct when written and decayed afterwards, in a repository whose whole
// history is one working day. The shape of the decay is what this test targets:
// in three separate cases a commit corrected ONE copy of a figure and left
// another standing. #72 fixed the benign count in README's table and left the
// summary paragraph four lines up. #89 fixed a figure in testing.md and left both
// code copies. #66 fixed an ablation in the design doc and left the comment in
// rules.go.
//
// The audit also noted which figures had NOT gone stale: the one already pinned
// by an assertion in this package. So the remedy is narrow and evidence-backed
// rather than a general "recheck the docs" gate -- 26 of the 115 claims are not
// recomputable at all, so such a gate could never be complete.
//
// SCOPE, deliberately small. Only counts that (a) have gone stale in practice and
// (b) the repository can compute on demand. Measured values that need a corpus
// run, a live server, or a recorded capture are NOT here: pinning those would
// make this suite slow and brittle, and they are graded elsewhere.
func TestPublishedCountsMatchTheRepository(t *testing.T) {
	root := repoRoot(t)
	readme := readFile(t, filepath.Join(root, "README.md"))
	design := readFile(t, filepath.Join(root, "docs", "MVP-DESIGN.md"))

	benign, malicious := 0, 0
	for _, s := range corpus.All() {
		switch s.Kind {
		case corpus.KindBenign:
			benign++
		case corpus.KindMalicious:
			malicious++
		}
	}

	for _, tc := range []struct {
		what    string
		doc     string
		docName string
		pattern string
		want    int
	}{
		{"packages", readme, "README.md", `(\d+) packages`, countDirs(t, filepath.Join(root, "internal"))},
		{"commands", readme, "README.md", `(\d+) commands|and (four|three|five) commands`, countDirs(t, filepath.Join(root, "cmd"))},
		{"corpus scenarios", readme, "README.md", `(\d+) corpus`, len(corpus.All())},
		{"benign scenarios (summary)", readme, "README.md", `across (\w+) benign`, benign},
		{"corpus scenarios", design, "docs/MVP-DESIGN.md", `\((\d+) scenarios`, len(corpus.All())},
		{"benign scenarios", design, "docs/MVP-DESIGN.md", `(\d+) benign`, benign},
		{"malicious scenarios", design, "docs/MVP-DESIGN.md", `(\d+) malicious`, malicious},
	} {
		got, found := firstNumber(tc.doc, tc.pattern)
		if !found {
			t.Errorf("%s: no %q figure found with /%s/. Either the sentence was rewritten "+
				"and this check now verifies nothing, or the figure was removed. A check that "+
				"matches nothing is not a passing check.", tc.docName, tc.what, tc.pattern)
			continue
		}
		if got != tc.want {
			t.Errorf("%s publishes %d %s; the repository has %d. Update the document, or "+
				"this check.", tc.docName, got, tc.what, tc.want)
		}
	}
}

// Numbers are written as words as often as digits in this prose, and a check
// that only reads digits would silently stop covering a sentence the moment
// someone spelled one out -- which is exactly how "eleven benign scenarios"
// survived a commit that corrected the digit form four lines below it.
var words = map[string]int{
	"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7,
	"eight": 8, "nine": 9, "ten": 10, "eleven": 11, "twelve": 12, "thirteen": 13,
	"fourteen": 14, "fifteen": 15, "sixteen": 16, "seventeen": 17, "eighteen": 18,
	"nineteen": 19, "twenty": 20, "twentyfour": 24,
}

func firstNumber(doc, pattern string) (int, bool) {
	m := regexp.MustCompile(pattern).FindStringSubmatch(doc)
	if m == nil {
		return 0, false
	}
	for _, g := range m[1:] {
		if g == "" {
			continue
		}
		if n, err := strconv.Atoi(g); err == nil {
			return n, true
		}
		if n, ok := words[strings.ToLower(g)]; ok {
			return n, true
		}
	}
	return 0, false
}

func countDirs(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	n := 0
	for _, e := range entries {
		if e.IsDir() {
			n++
		}
	}
	return n
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return string(b)
}

func repoRoot(t *testing.T) string {
	t.Helper()
	out, err := exec.Command("git", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		t.Skipf("not in a git checkout: %v", err)
	}
	return strings.TrimSpace(string(out))
}

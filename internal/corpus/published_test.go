package corpus_test

import (
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/corpus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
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
	goPackages := func(pattern string) int {
		cmd := exec.Command("go", "list", pattern)
		cmd.Dir = root // the test runs with the package directory as cwd
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("go list %s: %v", pattern, err)
		}
		return len(strings.Fields(string(out)))
	}
	readme := readFile(t, filepath.Join(root, "README.md"))
	design := readFile(t, filepath.Join(root, "docs", "MVP-DESIGN.md"))
	// The third file, added because review seeded wrong counts here and the gate
	// stayed green: it read two documents while the decay it was written for is
	// a figure published in several. testing.md is also where the M3 gate text
	// lives, so it is read more often than either of the others.
	testing_ := readFile(t, filepath.Join(root, "docs", "design", "testing.md"))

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
		// go list, NOT a count of top-level directories. Two packages here are
		// nested -- internal/ledger/ledgertest and internal/source/fixture -- so
		// counting directories reported 15 where the toolchain reports 17, and
		// docs/ARCHITECTURE.md's own layout table agrees with the toolchain. The
		// first version pinned the wrong number and would have certified it
		// indefinitely.
		{"packages", readme, "README.md", `(\d+) packages`, goPackages("./internal/...")},
		{"commands", readme, "README.md", `(\d+) commands|and (four|three|five) commands`, goPackages("./cmd/...")},
		{"corpus scenarios", readme, "README.md", `(\d+) corpus`, len(corpus.All())},
		{"benign scenarios (summary)", readme, "README.md", `across (\w+) benign`, benign},
		{"corpus scenarios", design, "docs/MVP-DESIGN.md", `\((\d+) scenarios`, len(corpus.All())},
		{"benign scenarios", design, "docs/MVP-DESIGN.md", `(\d+) benign`, benign},
		{"malicious scenarios", design, "docs/MVP-DESIGN.md", `(\d+) malicious`, malicious},
		// ANCHORED to their sentence, not to the bare noun. A pattern of
		// `(\d+) scenarios` matches this document five times, and four of those
		// are denominators of unrelated measurements -- "0.111..1 (21
		// scenarios)" is a range over the scenarios that HAVE a modal share, not
		// a corpus total.
		//
		// That is the other half of the first-match problem, and checking every
		// occurrence makes it WORSE rather than better: matching all five and
		// demanding they equal 24 fails on figures that are perfectly correct.
		// Matching every occurrence is only safe when the pattern is specific
		// enough that every occurrence IS the same figure.
		{"corpus scenarios", testing_, "docs/design/testing.md",
			`internal/corpus` + "`" + `\*\*, ([\w-]+) scenarios`, len(corpus.All())},
		{"malicious scenarios", testing_, "docs/design/testing.md",
			`scenarios: (\w+)\s+malicious`, malicious},
		{"benign scenarios", testing_, "docs/design/testing.md",
			`malicious and (\w+) benign`, benign},
	} {
		found := allNumbers(tc.doc, tc.pattern)
		if len(found) == 0 {
			t.Errorf("%s: no %q figure found with /%s/. Either the sentence was rewritten "+
				"and this check now verifies nothing, or the figure was removed. A check that "+
				"matches nothing is not a passing check.", tc.docName, tc.what, tc.pattern)
			continue
		}
		// EVERY occurrence, not the first. Taking the first match is how this
		// check goes permanently blind: one earlier sentence mentioning the same
		// number satisfies it forever while the figure it was written to guard
		// rots below. Review demonstrated it -- an innocuous added sentence let
		// the status line decay to "41 packages, 99 corpus scenarios" unnoticed.
		//
		// It is also the only form that addresses the decay this check exists
		// for, which is a figure published twice and corrected once.
		for _, got := range found {
			if got != tc.want {
				t.Errorf("%s publishes %d %s; the repository has %d. Update the document, or "+
					"this check.", tc.docName, got, tc.what, tc.want)
			}
		}
	}
}

// Numbers are written as words as often as digits in this prose, and a check
// that only reads digits would silently stop covering a sentence the moment
// someone spelled one out -- which is exactly how "eleven benign scenarios"
// survived a commit that corrected the digit form four lines below it.
// Hyphens are stripped before lookup, so "twenty-four" resolves. The first
// version carried a "twentyfour" key that \w+ could never match, which implied
// hyphenated forms were handled when they were not -- and the only spelled-out
// 24 in the tree is hyphenated.
// The list held "twentyfour" as its own entry, so growing the corpus by two
// meant editing this map -- a manual step between "the corpus changed" and "the
// check works again", which is the shape of a check that eventually gets
// deleted for being annoying. Composed instead: a tens word may carry a units
// word, so twenty-six needs no entry and neither does the next one.
var words = map[string]int{
	"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7,
	"eight": 8, "nine": 9, "ten": 10, "eleven": 11, "twelve": 12, "thirteen": 13,
	"fourteen": 14, "fifteen": 15, "sixteen": 16, "seventeen": 17, "eighteen": 18,
	"nineteen": 19,
}

var tens = map[string]int{
	"twenty": 20, "thirty": 30, "forty": 40, "fifty": 50,
	"sixty": 60, "seventy": 70, "eighty": 80, "ninety": 90,
}

// spelled reads a written number, with or without its hyphen: "six", "twenty",
// "twenty-six", "twentysix".
func spelled(word string) (int, bool) {
	w := strings.ToLower(strings.ReplaceAll(word, "-", ""))
	if n, ok := words[w]; ok {
		return n, true
	}
	if n, ok := tens[w]; ok {
		return n, true
	}
	for t, tv := range tens {
		if rest, cut := strings.CutPrefix(w, t); cut && rest != "" {
			if u, ok := words[rest]; ok && u < 10 {
				return tv + u, true
			}
		}
	}
	return 0, false
}

func allNumbers(doc, pattern string) []int {
	var out []int
	for _, m := range regexp.MustCompile(pattern).FindAllStringSubmatch(doc, -1) {
		for _, g := range m[1:] {
			if g == "" {
				continue
			}
			if n, err := strconv.Atoi(g); err == nil {
				out = append(out, n)
				break
			}
			if n, ok := spelled(g); ok {
				out = append(out, n)
				break
			}
		}
	}
	return out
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

// repoRoot walks up to the directory holding go.mod.
//
// NOT `git rev-parse`. That SKIPPED silently whenever git could not answer -- a
// release tarball, a `git archive` extract, a container build that does not copy
// the .git directory, git missing from PATH -- and `go test ./...` prints ok for
// a skip. CI's anti-skip step covers only TestLive*, so this gate could have been
// reporting success while reading nothing. Review found it on the first try, by
// running the suite in a `git archive` extract.
//
// It also resolved the ENCLOSING repository rather than this module, so with the
// module nested inside an unrelated checkout it read the wrong README.
func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("working directory: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("no go.mod above %s; this check cannot locate the documents it "+
				"verifies, and a skip here would report success for work nobody did", dir)
		}
		dir = parent
	}
}

// TestNoCompiledBinariesAreTracked. `go build ./cmd/quell-publish` leaves its
// executable in the working directory, and `git add -A` put two of them --
// 18MB -- into a commit that CI passed without comment.
//
// A .gitignore alone would not have caught it: it only helps someone who has
// not already staged the file, and the mistake is made by staging everything.
//
// Verifying this check took three tries, which is the more useful lesson. The
// first two passed while proving nothing: .gitignore silently REFUSED the
// `git add`, so no binary was ever staged; then `go test` served a CACHED
// result, so the test did not run at all. Only `git add -f` plus `-count=1`
// actually exercised it. Both false greens looked exactly like a working gate.
func TestNoCompiledBinariesAreTracked(t *testing.T) {
	root := repoRoot(t)

	out, err := exec.Command("git", "-C", root, "ls-files", "-z").Output()
	if err != nil {
		t.Skipf("git ls-files: %v", err)
	}
	paths := strings.Split(strings.TrimRight(string(out), "\x00"), "\x00")
	if len(paths) == 0 || (len(paths) == 1 && paths[0] == "") {
		t.Fatal("git tracks no files, so this check verifies nothing")
	}

	// The Mach-O and ELF magic numbers. Reading four bytes beats shelling out
	// to file(1), which is not guaranteed to exist on a CI runner.
	magic := map[string]string{
		"\xcf\xfa\xed\xfe": "Mach-O 64-bit",
		"\xce\xfa\xed\xfe": "Mach-O 32-bit",
		"\xca\xfe\xba\xbe": "Mach-O universal",
		"\x7fELF":          "ELF",
	}

	checked := 0
	for _, rel := range paths {
		if rel == "" {
			continue
		}
		f, err := os.Open(filepath.Join(root, rel))
		if err != nil {
			continue // deleted from the working tree but still tracked
		}
		var head [4]byte
		n, _ := io.ReadFull(f, head[:])
		f.Close()
		checked++
		if n < 4 {
			continue
		}
		if kind, isBinary := magic[string(head[:])]; isBinary {
			t.Errorf("%s is a tracked %s executable; compiled commands do not belong "+
				"in the repository", rel, kind)
		}
	}
	if checked == 0 {
		t.Fatal("read no tracked files, so this check verifies nothing")
	}
	t.Logf("%d tracked files carry no executable header", checked)
}

// TestNoInternalDocumentsAreTracked. docs/Greg_design/ holds Elastio's own
// architecture documents, footered "ELASTIO INTERNAL -- NOT FOR EXTERNAL
// DISTRIBUTION", alongside review notes that quote them. They are the input to
// this work rather than part of it, and publishing them would be a disclosure
// rather than an untidy commit.
//
// `git add docs/` staged them three times in two days. Each time it was caught
// by reading `git status` before committing, which is not a control -- it is
// the same person noticing the same mistake, and the fourth time is the one
// that gets pushed.
//
// The .gitignore entry and this test are the two halves of one gate, exactly as
// for the tracked binaries above: the ignore stops the accident, this catches it
// if it happened anyway. Verified the way that comment says to -- `git add -f`
// plus `-count=1`, because .gitignore silently refusing the add and `go test`
// serving a cached result both look precisely like a working gate.
func TestNoInternalDocumentsAreTracked(t *testing.T) {
	root := repoRoot(t)

	out, err := exec.Command("git", "-C", root, "ls-files", "-z").Output()
	if err != nil {
		t.Skipf("git ls-files: %v", err)
	}
	paths := strings.Split(strings.TrimRight(string(out), "\x00"), "\x00")
	if len(paths) == 0 || (len(paths) == 1 && paths[0] == "") {
		t.Fatal("git tracks no files, so this check verifies nothing")
	}

	checked := 0
	for _, rel := range paths {
		if rel == "" {
			continue
		}
		checked++
		if strings.HasPrefix(rel, "docs/Greg_design/") {
			t.Errorf("%s is tracked; docs/Greg_design holds Elastio-internal documents "+
				"and committing one publishes it", rel)
		}
		// Quell authors no .docx. Every one that has ever appeared in this tree
		// arrived from Elastio, so the extension is a reliable second net for a
		// copy that was moved out of the directory above.
		if strings.EqualFold(filepath.Ext(rel), ".docx") {
			t.Errorf("%s is a tracked .docx; this repository authors none, so it came "+
				"from Elastio and does not belong here", rel)
		}
	}
	t.Logf("%d tracked files, none of them Elastio-internal documents", checked)
}

// TestTheCodeReviewBriefIsCurrent. The brief is the document handed to an
// outside reviewer, and it asks them to independently recompute every figure it
// publishes. Round 4 did, and found it wrong in five places at once: it said
// "26 labelled scenarios" and, six lines later, "24 corpus scenarios" -- the
// same document contradicting itself -- plus a stale test count, file count and
// package line counts.
//
// The response to round 3 had leaned on this repository's published-figure
// gates as the reason its numbers could be trusted. Those gates read README,
// MVP-DESIGN and design/testing. They had never read the brief. A gate's scope
// is part of its claim, and describing it more broadly than it reaches is how a
// document ends up trusted for a reason that does not apply to it.
//
// So this reads the brief. The package table is checked row by row rather than
// spot-checked, because the two figures that drifted were in rows nobody had
// reason to look at.
func TestTheCodeReviewBriefIsCurrent(t *testing.T) {
	root := repoRoot(t)
	brief := readFile(t, filepath.Join(root, "docs", "CODE-REVIEW-BRIEF.md"))

	// --- the repository-wide figures -------------------------------------
	for _, tc := range []struct {
		what    string
		pattern string
		want    int
	}{
		{"Go files", `(\d+) Go files`, countGoFiles(t, root)},
		{"test functions", `(\d+) test functions`, countTestFuncs(t, root)},
		{"corpus scenarios", `(\d+) corpus scenarios`, len(corpus.All())},
		{"corpus scenarios", `(\d+) labelled scenarios`, len(corpus.All())},
		{"corpus scenarios", `(\d+) scenarios, \d+ test functions`, len(corpus.All())},
	} {
		found := allNumbers(brief, tc.pattern)
		if len(found) == 0 {
			t.Errorf("CODE-REVIEW-BRIEF.md: no %s figure matched /%s/. A check that matches "+
				"nothing is not a passing check.", tc.what, tc.pattern)
			continue
		}
		for _, got := range found {
			if got != tc.want {
				t.Errorf("CODE-REVIEW-BRIEF.md publishes %d %s; the repository has %d", got, tc.what, tc.want)
			}
		}
	}

	// --- the package table, every row -------------------------------------
	//
	// FAILS CLOSED, and the first version did not. It matched
	// `internal/[a-z]+` and required ten matches, so renaming a row to
	// `internal/features-v2` made it stop matching: the test passed, logged 16
	// rows instead of 17, and certified a table it was no longer reading. That
	// is the exact vacuity this gate was written to prevent, in the gate.
	//
	// Reporting a denominator is only useful if an unexpected denominator
	// FAILS. So: match rows loosely, refuse any that will not parse, and pin
	// the package set against the toolchain in both directions -- a row for a
	// package that does not exist, and a package with no row, are both errors.
	codeRow := regexp.MustCompile("(?m)^\\| `([^`]+)` \\|([^|]*)\\|([^|]*)\\|")
	listed := map[string]bool{}
	checked := 0
	for _, m := range codeRow.FindAllStringSubmatch(brief, -1) {
		path := strings.TrimSpace(m[1])
		if !strings.HasPrefix(path, "internal/") {
			continue // some other table, or a prose row
		}
		prodCell, testCell := strings.TrimSpace(m[2]), strings.TrimSpace(m[3])
		wantProd, err1 := strconv.Atoi(prodCell)
		wantTest, err2 := strconv.Atoi(testCell)
		if err1 != nil || err2 != nil {
			t.Errorf("%s: the row's line counts are %q and %q, which are not numbers. A row "+
				"this check cannot parse is a row it is not checking.", path, prodCell, testCell)
			continue
		}
		if _, err := os.Stat(filepath.Join(root, path)); err != nil {
			t.Errorf("the brief lists %s, which is not a directory in this repository", path)
			continue
		}
		listed[path] = true
		checked++
		prod, test := countLines(t, filepath.Join(root, path))
		if prod != wantProd || test != wantTest {
			t.Errorf("%s: brief says %d production and %d test lines; measured %d and %d",
				path, wantProd, wantTest, prod, test)
		}
	}

	// The other direction. Without this a row can be DELETED rather than
	// renamed, and every remaining row still matches.
	for _, pkg := range topLevelPackages(t, filepath.Join(root, "internal")) {
		if !listed["internal/"+pkg] {
			t.Errorf("internal/%s has no row in the brief's package table; the table is "+
				"described as covering every internal package", pkg)
		}
	}
	if checked == 0 {
		t.Fatal("no package row was parsed, so this check verifies nothing")
	}
	t.Logf("%d package rows and 5 repository figures match the tree", checked)
}

// topLevelPackages names the directories directly under internal that hold Go
// files. Nested ones (ledger/ledgertest, source/fixture) are deliberately not
// returned: the brief's table describes directories, and its own line counts are
// per directory rather than per import tree.
func topLevelPackages(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	var out []string
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		prod, test := countLines(t, filepath.Join(dir, e.Name()))
		if prod+test > 0 {
			out = append(out, e.Name())
		}
	}
	return out
}

func atoi(t *testing.T, s string) int {
	t.Helper()
	n, err := strconv.Atoi(s)
	if err != nil {
		t.Fatalf("%q is not a number: %v", s, err)
	}
	return n
}

// countLines counts .go lines in one directory, production and test separately.
// Not recursive, because the brief's table describes directories rather than
// import trees -- internal/ledger's nested ledgertest is its own row's business.
func countLines(t *testing.T, dir string) (prod, test int) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("reading %s: %v", e.Name(), err)
		}
		n := strings.Count(string(b), "\n")
		if strings.HasSuffix(e.Name(), "_test.go") {
			test += n
		} else {
			prod += n
		}
	}
	return prod, test
}

func countGoFiles(t *testing.T, root string) int {
	t.Helper()
	n := 0
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && d.Name() == ".git" {
			return filepath.SkipDir
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), ".go") {
			n++
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walking %s: %v", root, err)
	}
	return n
}

func countTestFuncs(t *testing.T, root string) int {
	t.Helper()
	n := 0
	fn := regexp.MustCompile(`(?m)^func Test`)
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && d.Name() == ".git" {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		n += len(fn.FindAllIndex(b, -1))
		return nil
	})
	if err != nil {
		t.Fatalf("walking %s: %v", root, err)
	}
	return n
}

// TestTheLongestBenignRefillGapIsPublished measures how long a legitimate job
// takes to become EXPLAINED -- not how long until it happens to insert again.
//
// It exists because D-1 has to choose what happens when an analysis boundary
// falls between a destruction and the refill that explains it, and the options
// -- grace period, provisional finding, declared job pattern -- all turn on how
// long that wait really is.
//
// THE FIRST VERSION MEASURED THE WRONG TRANSITION. It recorded the first INSERT
// on a relation after any DELETE or TRUNCATE, which is not what the
// discriminator does: after keyed deletes it needs the DELETED IDENTITIES back,
// at the reload ratio, and ordinary insert traffic never satisfies that. Round 5
// showed three of the five scenarios it counted are never refilled at any
// duration, which made "a one-minute grace period covers four of five" false as
// a statement about this detector. The maximum happened to be right because it
// came from a real truncate-and-reload cycle; the distribution around it was an
// artefact of the measure.
//
// So this replays growing prefixes through features.Compute and asks the
// question the rule asks: has the destruction stopped being unexplained? That
// is the transition a grace period would have to wait for.
//
// It is a FLOOR, not a bound. It says a grace period shorter than this misjudges
// a scenario we already have; it cannot say a longer one is safe, because a real
// nightly ETL may wait hours and no authored scenario here does.
func TestTheLongestBenignRefillGapIsPublished(t *testing.T) {
	// Measured 2026-08-31 by replaying prefixes: ben-12-etl-reload-later-transaction
	// truncates analytics.fact_shipment and is not explained until the reload
	// commits 19 minutes later. ben-11 explains itself within its own transaction.
	const published = 1140 * time.Second

	root := repoRoot(t)
	longest, where := time.Duration(0), ""
	qualified, scanned := 0, 0

	for _, sc := range corpus.All() {
		if sc.Kind != corpus.KindBenign {
			continue
		}
		f, err := os.Open(filepath.Join(root, "testdata", "corpus", sc.ID+".ndjson"))
		if err != nil {
			t.Fatalf("%s: %v", sc.ID, err)
		}
		envs, err := evidence.ReadNDJSON(f)
		f.Close()
		if err != nil {
			t.Fatalf("%s: %v", sc.ID, err)
		}
		scanned++

		// EVERY cycle, not the first. A grace period has to survive the worst
		// wait in a job, and ben-12 reloads more than once: stopping at the
		// first transition reported 41s for a scenario whose longest wait is
		// far longer, which is the same shape of error as measuring the wrong
		// transition -- a number that is true about something nobody asked.
		var unexplainedSince time.Time
		explained := false
		for i := range envs {
			set := features.Compute(envs[:i+1], nil)
			if len(set.DestroyedRelations) == 0 {
				continue
			}
			at := envs[i].CommitTime.Time()
			if len(set.UnrefilledRelations) > 0 {
				if unexplainedSince.IsZero() {
					unexplainedSince = at
				}
				continue
			}
			if !unexplainedSince.IsZero() {
				if gap := at.Sub(unexplainedSince); gap > longest {
					longest, where = gap, sc.ID
				}
				unexplainedSince = time.Time{}
			}
			explained = true
		}
		if explained {
			qualified++
		}
	}

	if scanned == 0 {
		t.Fatal("no benign scenario was read, so this measures nothing")
	}
	if qualified == 0 {
		t.Fatal("no benign scenario ever became explained, so there is no gap to measure " +
			"and the published figure describes nothing")
	}
	if longest != published {
		t.Errorf("the longest benign destruction-to-EXPLAINED gap is %s (%s); the published "+
			"figure is %s. A grace period is chosen from this number, so update both "+
			"together or neither.", longest, where, published)
	}
	t.Logf("longest benign destruction-to-explained gap: %s, in %s. %d of %d benign scenarios "+
		"ever become explained at all; the rest are never suppressed by refill at any duration.",
		longest, where, qualified, scanned)
}

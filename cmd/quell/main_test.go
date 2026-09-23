// Tests for the product's only output surface.
//
// They drive a COMPILED BINARY rather than calling functions, because the three
// things most worth pinning here are not visible from inside the process: the
// exit status, which is what a cron or a CI job acts on without parsing; the
// stdout/stderr split, which is what makes the output pipeable; and the refusals,
// which call os.Exit and cannot be observed any other way.
//
// `go run .` is deliberately not used, unlike cmd/tools/quell-capture's precedent: it
// writes "exit status 3" to stderr on any non-zero exit, which would contaminate
// every stderr assertion below with text the real binary never emits.
//
// COVERAGE. An exec-driven suite reports 0.0% under `go test -cover`, because the
// statements execute in a subprocess. To measure the binary instead of the test
// process:
//
//	mkdir -p /tmp/quellcov
//	QUELL_COVERDIR=/tmp/quellcov go test ./cmd/quell
//	go tool covdata percent -i=/tmp/quellcov
//
// The variable is our own rather than GOCOVERDIR, which the toolchain sets for
// its own purposes: opting in explicitly keeps the two from writing into one
// another's directory.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

var binary string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "quell-cli-test")
	if err != nil {
		fmt.Fprintf(os.Stderr, "temp dir: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(dir)

	binary = filepath.Join(dir, "quell")
	args := []string{"build", "-o", binary}
	if os.Getenv("QUELL_COVERDIR") != "" {
		args = append(args, "-cover", "-coverpkg=github.com/elastio/database-monitoring-agent/cmd/quell")
	}
	args = append(args, ".")

	build := exec.Command("go", args...)
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		fmt.Fprintf(os.Stderr, "building quell: %v\n", err)
		os.Exit(1)
	}

	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// WITHOUT THIS TEST THE WHOLE FILE GOES STALE, SILENTLY.
//
// Measured on go1.26.2: edit cmd/quell/main.go so that the suite genuinely fails,
// and `go test ./cmd/quell` still answers `ok (cached)` from a cleared cache,
// while `go test -count=1` fails on the same tree. A syntax error IS caught, so
// the package is compiled — it is the cached RESULT that is served for a binary
// that no longer matches. `make test` runs plain `go test ./...`, so the
// consequence is a gate reporting green on a CLI it never ran. That is the
// failure class this repository already names twice: a check that never runs is
// indistinguishable from a check that passes.
//
// The repair is to make the dependency visible to the toolchain. `go test`
// records the files a test process opens and hashes them into the cache key, so
// reading the sources here is enough — and the dependency is real, since the
// suite compiles a binary out of exactly these bytes.
//
// IT MUST BE A TEST RATHER THAN PART OF TestMain. The recorder is installed by
// testing.M.Run, so anything read before it — TestMain's own build step included
// — is invisible. That was the first attempt and it changed nothing.
func TestTheTestCacheSeesTheCommandSource(t *testing.T) {
	sources, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("listing package sources: %v", err)
	}
	read := 0
	for _, src := range sources {
		if strings.HasSuffix(src, "_test.go") {
			continue
		}
		if _, err := os.ReadFile(src); err != nil {
			t.Fatalf("reading %s: %v", src, err)
		}
		read++
	}
	// The positive control. If the working directory ever stops being the package
	// directory the glob returns nothing, every source goes undeclared, and the
	// staleness returns with no symptom at all.
	if read == 0 {
		t.Fatal("no non-test sources were read; a change to the CLI would not invalidate the cached result")
	}
}

// result is deliberately three separate fields. Merging the two streams is the
// mistake this file exists to prevent, and a helper that merged them could not
// prove they were separate.
type result struct {
	stdout string
	stderr string
	exit   int
}

func run(t *testing.T, stdin string, args ...string) result {
	t.Helper()
	cmd := exec.Command(binary, args...)
	cmd.Stdin = strings.NewReader(stdin)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if dir := os.Getenv("QUELL_COVERDIR"); dir != "" {
		cmd.Env = append(os.Environ(), "GOCOVERDIR="+dir)
	}

	err := cmd.Run()
	r := result{stdout: out.String(), stderr: errb.String()}
	var ee *exec.ExitError
	switch {
	case err == nil:
		r.exit = 0
	case errors.As(err, &ee):
		r.exit = ee.ExitCode()
	default:
		t.Fatalf("running quell %v: %v", args, err)
	}
	return r
}

// --- evidence construction -------------------------------------------------
//
// Built through internal/evidence rather than typed as JSON so the fixtures are
// canonical by construction and cannot drift from the wire format the CLI reads.

func split(rel string) (string, string) {
	i := strings.Index(rel, ".")
	return rel[:i], rel[i+1:]
}

func change(seq int, op evidence.Operation, rel string, key int) evidence.Change {
	schema, table := split(rel)
	c := evidence.Change{Seq: seq, Operation: op, Schema: schema, Table: table}
	if op != evidence.OpTruncate {
		id := fmt.Sprintf("%d", key)
		c.Key = map[string]*string{"id": &id}
	}
	return c
}

// rows builds n changes of one operation against one relation, with distinct
// keys. Invariant 10: a row can only be deleted once, so keys never repeat.
func rows(op evidence.Operation, rel string, n, firstKey int) []evidence.Change {
	out := make([]evidence.Change, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, change(i+1, op, rel, firstKey+i))
	}
	return out
}

func tx(ordinal uint64, changes ...evidence.Change) evidence.Envelope {
	// Renumber, because the evidence contract requires seq contiguous from 0
	// and `rows` numbers from 1. Nothing noticed until the ledger joined the
	// path: cmd/quell computed features over these fixtures happily, and
	// ledger.Accept refuses them -- it stores evidence, it does not repair it.
	// The fixtures were describing a stream PostgreSQL cannot emit.
	for i := range changes {
		changes[i].Seq = i
	}
	return evidence.Envelope{
		SchemaVersion:  evidence.SchemaVersion,
		SourceID:       "test",
		SourceType:     evidence.SourcePostgreSQL,
		Lineage:        "1",
		TransactionRef: fmt.Sprintf("%d", 900+ordinal),
		Begin:          evidence.Position{Raw: fmt.Sprintf("0/%d", ordinal*2-1), Ordinal: ordinal*2 - 1},
		Commit:         evidence.Position{Raw: fmt.Sprintf("0/%d", ordinal*2), Ordinal: ordinal * 2},
		CommitTime: evidence.NewTimestamp(
			time.Date(2026, 8, 20, 12, 0, int(ordinal), 0, time.UTC)),
		Changes: changes,
	}
}

func ndjson(t *testing.T, envelopes ...evidence.Envelope) string {
	t.Helper()
	var buf bytes.Buffer
	if err := evidence.WriteNDJSON(&buf, envelopes); err != nil {
		t.Fatalf("writing evidence: %v", err)
	}
	return buf.String()
}

// deletes is the commonest shape: one transaction removing n rows of one
// relation. It takes no *testing.T because marshalling a well-formed envelope
// cannot fail, and a panic here is a broken test rather than a failed assertion.
func deletes(n int, rel string) string {
	var buf bytes.Buffer
	if err := evidence.WriteNDJSON(&buf, []evidence.Envelope{tx(1, rows(evidence.OpDelete, rel, n, 1)...)}); err != nil {
		panic(err)
	}
	return buf.String()
}

func sizesFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "sizes.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("writing sizes file: %v", err)
	}
	return path
}

// --- 1. the exit-status contract -------------------------------------------
//
// Four codes, four meanings, and they must stay distinct: an undecidable verdict
// and a crash sharing a code would tell a cron that incomplete evidence is a bug
// in the tool. Each case below names the verdict it is pinning, so a change to
// the mapping fails with the reason rather than with a number.

func TestExitStatusCarriesTheVerdict(t *testing.T) {
	// A relation of 3 rows losing 2 is 66.7%, above the 60% default.
	finding := deletes(2, "public.orders")
	small := sizesFile(t, `{"public.orders":3}`)
	large := sizesFile(t, `{"public.orders":100}`)

	// Deleted then repopulated at ratio 1.0: the refill discriminator explains it.
	// THE SAME TEN ROWS come back, which is what a reload is. This fixture used
	// to delete keys 1-10 and insert keys 500-509 -- disjoint rows, counted as a
	// reload because the ROW COUNTS matched. That is the defect in #65: an
	// attacker deleting during business hours got suppression free, from
	// unrelated traffic they neither controlled nor generated.
	reload := ndjson(t,
		tx(1, rows(evidence.OpDelete, "public.orders", 10, 1)...),
		tx(2, rows(evidence.OpInsert, "public.orders", 10, 1)...))

	cases := []struct {
		name    string
		stdin   string
		args    []string
		exit    int
		verdict string
	}{
		{"a finding is 2", finding, []string{"-sizes", small}, 2, "FINDING"},
		{"an undecidable verdict is 3", finding, nil, 3, "UNDECIDABLE"},
		{"below threshold is 0", finding, []string{"-sizes-counted", "-sizes", large}, 0, "below threshold"},

		// THE SAME INPUT WITHOUT THE VOUCH IS NOT AN ALL-CLEAR (#103).
		//
		// This is the defect that outranked every other finding of its review,
		// because it is the only one that is silent in the direction that
		// matters. Measured then, through the real chain, on a transaction that
		// deleted an ENTIRE 1000-row table:
		//
		//	denominator 1000   FINDING, up to 100.0% of a single relation
		//	denominator 2000   no finding -- below threshold          exit 0
		//
		// And a denominator twice the truth is not operator error: `-sizes` is
		// documented as "sampled BEFORE the window", and sampling before is
		// exactly what produces a stale-high estimate. Following the
		// instructions returned exit 0 for a customer's emptied table.
		//
		// So an estimate nobody vouched for may not produce an all-clear. It
		// produces UNDECIDABLE, which is loud. The line above and this one are
		// the same evidence and the same sizes, differing only in whether the
		// operator claims the numbers are counts -- which is the whole point.
		{"below threshold on an UNVOUCHED estimate is 3", finding, []string{"-sizes", large}, 3, "UNDECIDABLE"},
		{"suppressed is 0", reload, []string{"-sizes-counted", "-sizes", large}, 0, "explained"},
		{"nothing destroyed is 0", ndjson(t, tx(1, change(1, evidence.OpInsert, "public.notes", 1))), nil, 0, "nothing destroyed"},
		{"a failure to run is 1", "not json\n", nil, 1, ""},
	}

	seen := map[int]bool{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := run(t, tc.stdin, tc.args...)
			if r.exit != tc.exit {
				t.Fatalf("exit %d, want %d\nstdout:\n%s\nstderr:\n%s", r.exit, tc.exit, r.stdout, r.stderr)
			}
			if tc.verdict != "" && !strings.Contains(r.stdout, tc.verdict) {
				t.Errorf("the report does not say %q:\n%s", tc.verdict, r.stdout)
			}
		})
		seen[tc.exit] = true
	}

	// The codes must be four DIFFERENT numbers. A mapping that collapsed two of
	// them would still pass every case above if the cases were written to match.
	for _, code := range []int{0, 1, 2, 3} {
		if !seen[code] {
			t.Errorf("exit %d is never produced by any case; the contract claims four distinct codes", code)
		}
	}
}

// A GAP FORCES EXIT 3 WHATEVER THE DESTRUCTION VERDICT.
//
// This was recently wrong, and the failure is silent in the worst way: gaps used
// to be consulted only when the window carried no destruction at all, so one
// ordinary delete beside a dropped partition returned exit 0 — telling a cron
// there is nothing to look at about a table that lost every row.
//
// Both arms are checked, and each carries its own control: the SAME evidence and
// the SAME before-sizes without `-sizes-after` must exit 0. Without the control
// the test would pass on a binary that exited 3 unconditionally.
func TestAGapForcesExitThreeWhateverTheDestructionVerdict(t *testing.T) {
	before := sizesFile(t, `{"public.orders":100,"public.archive":1000}`)
	after := sizesFile(t, `{"public.orders":100,"public.archive":0}`)

	// THE SAME TEN ROWS come back, which is what a reload is. This fixture used
	// to delete keys 1-10 and insert keys 500-509 -- disjoint rows, counted as a
	// reload because the ROW COUNTS matched. That is the defect in #65: an
	// attacker deleting during business hours got suppression free, from
	// unrelated traffic they neither controlled nor generated.
	reload := ndjson(t,
		tx(1, rows(evidence.OpDelete, "public.orders", 10, 1)...),
		tx(2, rows(evidence.OpInsert, "public.orders", 10, 1)...))

	cases := []struct {
		name    string
		stdin   string
		verdict string
	}{
		{"below threshold plus a gap", deletes(2, "public.orders"), "below threshold"},
		{"suppressed plus a gap", reload, "explained"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			control := run(t, tc.stdin, "-sizes-counted", "-sizes", before)
			if control.exit != 0 {
				t.Fatalf("control exited %d, so the test below proves nothing:\n%s", control.exit, control.stdout)
			}

			r := run(t, tc.stdin, "-sizes-counted", "-sizes", before, "-sizes-after", after)
			if r.exit != 3 {
				t.Errorf("exit %d with a 1000-row silent collapse in the window, want 3\n%s", r.exit, r.stdout)
			}
			// The verdict itself is unchanged: the gap is carried ALONGSIDE it,
			// not instead of it. A binary that promoted every gap to
			// observation_with_gap would also exit 3 and would be wrong.
			if !strings.Contains(r.stdout, tc.verdict) {
				t.Errorf("the destruction verdict changed; expected %q:\n%s", tc.verdict, r.stdout)
			}
			if !strings.Contains(r.stdout, "public.archive") {
				t.Errorf("the gap is not reported at all:\n%s", r.stdout)
			}
		})
	}
}

// A finding outranks a gap: 2, not 3. Pinned because the switch reads as though
// the gap arm might win, and because "the worse of the two" is the only ordering
// that lets a cron act on the highest code it sees.
func TestAFindingWithAGapStillExitsTwo(t *testing.T) {
	before := sizesFile(t, `{"public.orders":3,"public.archive":1000}`)
	after := sizesFile(t, `{"public.orders":1,"public.archive":0}`)

	r := run(t, deletes(2, "public.orders"), "-sizes-counted", "-sizes", before, "-sizes-after", after)
	if r.exit != 2 {
		t.Errorf("exit %d, want 2: a finding outranks the gap beside it\n%s", r.exit, r.stdout)
	}
	if !strings.Contains(r.stdout, "SEPARATELY") {
		t.Errorf("the finding does not carry the gap alongside it:\n%s", r.stdout)
	}
}

// Every refusal writes to stderr and leaves stdout EMPTY. A consumer piping
// stdout into a JSON parser must get nothing rather than half a document.
func TestRefusalsLeaveStdoutEmpty(t *testing.T) {
	cases := []struct {
		name  string
		stdin string
		args  []string
	}{
		{"no evidence", "", nil},
		{"malformed evidence", "not json\n", nil},
		{"unreadable sizes", deletes(1, "public.orders"), []string{"-sizes", "/nonexistent/sizes.json"}},
		{"sizes-after without sizes", deletes(1, "public.orders"), []string{"-sizes-after", "/nonexistent/after.json"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, args := range [][]string{tc.args, append([]string{"-json"}, tc.args...)} {
				r := run(t, tc.stdin, args...)
				if r.exit != 1 {
					t.Errorf("%v: exit %d, want 1", args, r.exit)
				}
				if r.stdout != "" {
					t.Errorf("%v: stdout is not empty on a refusal:\n%s", args, r.stdout)
				}
				if !strings.HasPrefix(r.stderr, "quell: ") {
					t.Errorf("%v: stderr does not name the tool: %q", args, r.stderr)
				}
			}
		})
	}
}

// --- 2. readSizes ----------------------------------------------------------

func TestReadSizesRefusesWhatCannotBeADenominator(t *testing.T) {
	cases := []struct {
		name string
		body string
		says string
	}{
		{"malformed json", "not json", "table sizes in"},
		{"a json array", "[]", "cannot unmarshal array"},
		{"a wrong value type", `{"public.orders":"100"}`, "cannot unmarshal string"},
		// The empty-object refusal has a stated reason and the reason is the
		// point: proceeding would turn every proportion into "unknown" and make
		// that look like a property of the data rather than of the invocation.
		{"an empty object", "{}", "worse than none, because it looks like one"},
		// `null` unmarshals into a nil map, which is len 0. It must land on the
		// same refusal rather than being treated as "no -sizes given at all".
		{"json null", "null", "worse than none, because it looks like one"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := sizesFile(t, tc.body)
			r := run(t, deletes(2, "public.orders"), "-sizes-counted", "-sizes", path)
			if r.exit != 1 {
				t.Fatalf("exit %d, want 1\nstdout:\n%s", r.exit, r.stdout)
			}
			if !strings.Contains(r.stderr, tc.says) {
				t.Errorf("stderr does not say %q:\n%s", tc.says, r.stderr)
			}
			// Naming the file is what makes the error actionable when a wrapper
			// script passes the wrong path.
			if !strings.Contains(r.stderr, path) {
				t.Errorf("the error does not name the file:\n%s", r.stderr)
			}
		})
	}
}

// A missing file is refused rather than silently treated as "no sizes supplied".
// Silently continuing is the same failure the empty-object refusal describes, and
// it is likelier: a typo'd path from a wrapper script.
func TestReadSizesRefusesAMissingFile(t *testing.T) {
	for _, flag := range []string{"-sizes", "-sizes-after"} {
		args := []string{flag, "/nonexistent/sizes.json"}
		if flag == "-sizes-after" {
			// -sizes-after is only reached once -sizes is present.
			args = append([]string{"-sizes", sizesFile(t, `{"public.orders":100}`)}, args...)
		}
		r := run(t, deletes(2, "public.orders"), args...)
		if r.exit != 1 {
			t.Errorf("%s: exit %d, want 1\n%s", flag, r.exit, r.stdout)
		}
		if !strings.Contains(r.stderr, "reading table sizes") {
			t.Errorf("%s: stderr does not say the file could not be read:\n%s", flag, r.stderr)
		}
	}
}

// A SIZES FILE OF ZEROES IS ACCEPTED. THIS PINS A DEFECT, NOT A CONTRACT.
//
// The empty-object refusal exists because "a file that supplies no denominator is
// worse than none, because it looks like one". A file of zeroes is exactly that
// file: it passes the len() > 0 test, supplies no usable denominator, and every
// proportion downstream reads "unknown". The refusal is written against the
// SHAPE of the map rather than against its MEANING.
//
// It degrades safely today only because internal/features guards with `size > 0`
// — the CLI itself does not. Pinned so that teaching readSizes to refuse a
// non-positive size is a deliberate act that updates this test, rather than a
// change nothing notices. See the negative-size case below, where the same hole
// does NOT degrade safely.
func TestASizesFileOfZeroesIsAcceptedAndOnlyDegradesToUndecidable(t *testing.T) {
	path := sizesFile(t, `{"public.orders":0}`)
	r := run(t, deletes(2, "public.orders"), "-sizes", path)

	if r.exit != 3 {
		t.Fatalf("exit %d, want 3 (undecidable)\nstdout:\n%s\nstderr:\n%s", r.exit, r.stdout, r.stderr)
	}
	if !strings.Contains(r.stdout, "UNDECIDABLE") {
		t.Errorf("a zero denominator did not produce an undecidable verdict:\n%s", r.stdout)
	}
	if !strings.Contains(r.stdout, "unknown") {
		t.Errorf("a zero size is not reported as an unknown table size:\n%s", r.stdout)
	}
}

// A NEGATIVE SIZE FABRICATES A GAP LARGER THAN THE TABLE. THIS PINS A DEFECT.
//
// readSizes accepts a negative row count without complaint, and unlike the
// features path — which guards with `size > 0` — the enrichment path copies the
// value straight into a snapshot. The result, measured: a 100-row relation with
// an after-size of -1000 is reported as having lost 1,100 rows, "1100.0% of the
// relation", with exit 3. That is the product's most serious sentence ("data left
// with no event to explain it") produced entirely by arithmetic on an impossible
// input.
//
// A row count below zero is not a number a catalog can produce, so the fix is a
// refusal in readSizes with a stated reason, exactly as for the empty object.
// WHEN THAT LANDS, THIS TEST MUST BE REPLACED by one asserting exit 1 — it is
// here so the repair is deliberate, and so the defect cannot be quietly widened
// in the meantime.
func TestANegativeSizeFabricatesAGapLargerThanTheRelation(t *testing.T) {
	before := sizesFile(t, `{"public.orders":100}`)
	after := sizesFile(t, `{"public.orders":-1000}`)
	quiet := ndjson(t, tx(1, change(1, evidence.OpInsert, "public.notes", 1)))

	r := run(t, quiet, "-sizes", before, "-sizes-after", after)
	if r.exit != 3 {
		t.Fatalf("exit %d; the defect this pins may have been fixed — if so, replace this test\nstdout:\n%s\nstderr:\n%s",
			r.exit, r.stdout, r.stderr)
	}
	if !strings.Contains(r.stdout, "1100 row(s)") {
		t.Errorf("the fabricated gap is not the one measured; re-check before changing this test:\n%s", r.stdout)
	}
	if !strings.Contains(r.stdout, "1100.0% of the relation") {
		t.Errorf("expected the impossible percentage that gives the defect away:\n%s", r.stdout)
	}
}

// --- 3. removedPerRelation -------------------------------------------------

// THE TRUNCATE SUBSTITUTION, WITH ITS CONTROL.
//
// A truncate carries no row count in the replication stream, so removedPerRelation
// substitutes the relation's before-size: a truncate removes everything. Without
// the substitution a fully explained truncate-and-drop-to-zero looks like a silent
// collapse — the one conclusion this whole path exists to avoid drawing wrongly.
//
// The control is what makes this a test rather than an observation: the SAME size
// change with a stream that carried no truncate MUST report the gap. Delete the
// substitution loop from removedPerRelation and the first half fails; delete the
// gap machinery and the second half fails.
func TestATruncateSubstitutesTheBeforeSizeSoItIsNotASilentCollapse(t *testing.T) {
	before := sizesFile(t, `{"public.orders":500}`)
	after := sizesFile(t, `{"public.orders":0}`)

	truncated := ndjson(t, tx(1, change(1, evidence.OpTruncate, "public.orders", 0)))
	r := run(t, truncated, "-sizes", before, "-sizes-after", after)

	if strings.Contains(r.stdout, "GAPS") {
		t.Errorf("a truncate the stream carried was reported as a silent collapse:\n%s", r.stdout)
	}
	if r.exit != 2 {
		t.Errorf("exit %d, want 2: the truncate itself is a finding at 100%% of the relation\n%s", r.exit, r.stdout)
	}

	// The control: the same 500 -> 0 with nothing in the stream to explain it.
	quiet := ndjson(t, tx(1, change(1, evidence.OpInsert, "public.notes", 1)))
	c := run(t, quiet, "-sizes", before, "-sizes-after", after)
	if !strings.Contains(c.stdout, "GAPS") {
		t.Fatalf("the control did not report a gap, so the test above proves nothing:\n%s", c.stdout)
	}
	if !strings.Contains(c.stdout, "500 row(s)") {
		t.Errorf("the control's gap is not the whole relation:\n%s", c.stdout)
	}
	if c.exit != 3 {
		t.Errorf("control exit %d, want 3", c.exit)
	}
}

// A TRUNCATE WHOSE RELATION HAS NO BEFORE-SIZE.
//
// The substitution is guarded on the relation being present in the before-sizes
// map, so a truncate of a relation nobody sampled contributes ZERO removed rows —
// a map entry asserting that a truncate removed nothing.
//
// Today that is harmless and, read narrowly, correct: with no earlier size the
// comparison is Unknown, Collapses filters Unknown out, and no gap is claimed. A
// verdict of undecidable is the honest answer to "how much of that table went".
//
// It is pinned because the zero is a LATENT wrong value rather than an abstention.
// It reaches enrich.Compare, which builds its relation set from the union of both
// snapshots AND this map, so the entry actively pulls the relation into a
// comparison while understating it. Anything that gives the relation a
// before-size by another route — a merged catalog sample, a default, a widened
// Unknown branch — turns "no claim" into "the entire table vanished silently".
func TestATruncatedRelationWithNoBeforeSizeClaimsNoGap(t *testing.T) {
	truncated := ndjson(t, tx(1, change(1, evidence.OpTruncate, "public.orders", 0)))

	cases := []struct{ name, before, after string }{
		{"absent from both samples", `{"public.other":10}`, `{"public.other":10}`},
		{"absent from the earlier sample only", `{"public.other":10}`, `{"public.other":10,"public.orders":0}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := run(t, truncated, "-sizes", sizesFile(t, tc.before), "-sizes-after", sizesFile(t, tc.after))
			if strings.Contains(r.stdout, "GAPS") {
				t.Errorf("a gap was claimed for a relation with no earlier size:\n%s", r.stdout)
			}
			if r.exit != 3 || !strings.Contains(r.stdout, "UNDECIDABLE") {
				t.Errorf("exit %d; expected an undecidable verdict rather than a claim\n%s", r.exit, r.stdout)
			}
			if !strings.Contains(r.stdout, "unknown") {
				t.Errorf("the truncated relation is not reported with an unknown size:\n%s", r.stdout)
			}
		})
	}
}

// THE OTHER HALF OF removedPerRelation: ordinary deletes must be handed to the
// comparison too, or every visible deletion is re-reported as a silent collapse.
//
// This is the loud failure, not a subtle one — the product would tell an operator
// that rows it watched leave "left with no event to explain them" — and it was
// missing from the first draft of this file, which is why it is here: the
// truncate path was tested and the delete path beside it was not.
func TestObservedDeletesAccountForTheSizeTheyRemoved(t *testing.T) {
	before := sizesFile(t, `{"public.orders":100}`)
	after := sizesFile(t, `{"public.orders":40}`)

	r := run(t, deletes(60, "public.orders"), "-sizes", before, "-sizes-after", after)
	if strings.Contains(r.stdout, "GAPS") {
		t.Errorf("60 deletes the stream carried were re-reported as unexplained:\n%s", r.stdout)
	}
	if r.exit != 2 {
		t.Errorf("exit %d, want 2: 60%% of a relation is at the reporting threshold\n%s", r.exit, r.stdout)
	}

	// The control: the same 100 -> 40 with a stream that carried nothing.
	quiet := ndjson(t, tx(1, change(1, evidence.OpInsert, "public.notes", 1)))
	c := run(t, quiet, "-sizes", before, "-sizes-after", after)
	if !strings.Contains(c.stdout, "60 row(s)") {
		t.Fatalf("the control did not report the 60-row gap, so the test above proves nothing:\n%s", c.stdout)
	}
}

// Deletes and a truncate on the same relation must not double-count: the
// before-size is the ceiling on what could have been removed, so substituting it
// stands in for both. Over-counting would explain away a real collapse.
func TestDeletesBesideATruncateDoNotOverCount(t *testing.T) {
	before := sizesFile(t, `{"public.orders":500}`)
	after := sizesFile(t, `{"public.orders":0}`)

	stream := ndjson(t,
		tx(1, rows(evidence.OpDelete, "public.orders", 100, 1)...),
		tx(2, change(1, evidence.OpTruncate, "public.orders", 0)))

	r := run(t, stream, "-sizes", before, "-sizes-after", after)
	if strings.Contains(r.stdout, "GAPS") {
		t.Errorf("a window the stream fully explains was reported as a silent collapse:\n%s", r.stdout)
	}
}

// --- 4. -sizes-after without -sizes ----------------------------------------

// The refusal must state its reason, and it must come BEFORE the after-file is
// read. Checked with a path that does not exist: if the read happened first the
// operator would be sent to fix a file that was never the problem.
func TestSizesAfterWithoutSizesIsRefusedBeforeTheFileIsRead(t *testing.T) {
	r := run(t, deletes(2, "public.orders"), "-sizes-after", "/nonexistent/after.json")

	if r.exit != 1 {
		t.Fatalf("exit %d, want 1\nstdout:\n%s", r.exit, r.stdout)
	}
	if !strings.Contains(r.stderr, "a collapse is a comparison") {
		t.Errorf("the refusal does not state its reason:\n%s", r.stderr)
	}
	if strings.Contains(r.stderr, "reading table sizes") {
		t.Errorf("the after file was read before the flag combination was checked:\n%s", r.stderr)
	}
}

// The converse: -sizes alone is a complete invocation. Otherwise the check above
// could be satisfied by refusing both.
func TestSizesAloneIsAccepted(t *testing.T) {
	r := run(t, deletes(2, "public.orders"), "-sizes-counted", "-sizes", sizesFile(t, `{"public.orders":100}`))
	if r.exit != 0 {
		t.Errorf("exit %d, want 0\nstdout:\n%s\nstderr:\n%s", r.exit, r.stdout, r.stderr)
	}
}

// --- 5. the JSON output ----------------------------------------------------

// -json must put ONE json document on stdout and nothing else, or the output
// cannot be piped into a parser. It round-trips through the same type the CLI
// encodes, so a field that serialises but does not deserialise is caught here
// rather than by whatever consumes it.
func TestJSONRoundTrips(t *testing.T) {
	before := sizesFile(t, `{"public.orders":3,"public.archive":1000}`)
	after := sizesFile(t, `{"public.orders":1,"public.archive":0}`)

	r := run(t, deletes(2, "public.orders"), "-json", "-source", "test", "-sizes", before, "-sizes-after", after)
	if r.stderr != "" {
		t.Errorf("stderr is not empty:\n%s", r.stderr)
	}

	var f rules.Finding
	dec := json.NewDecoder(strings.NewReader(r.stdout))
	if err := dec.Decode(&f); err != nil {
		t.Fatalf("stdout is not a finding: %v\n%s", err, r.stdout)
	}
	// One document, because this window has no rewrites for the second detector
	// to report. Two would also be valid NDJSON -- what would not be valid is a
	// second document that failed to decode, which the loop above would catch.
	if dec.More() {
		t.Errorf("stdout carries a second document on a window with nothing for the " +
			"overwrite detector to say")
	}

	// Compact, matching the emitted format. Indenting here would compare the
	// formatter rather than the round trip, which is what this test is for.
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	if err := enc.Encode(f); err != nil {
		t.Fatalf("re-encoding: %v", err)
	}
	if buf.String() != r.stdout {
		t.Errorf("the finding does not round trip.\n--- emitted ---\n%s\n--- re-encoded ---\n%s", r.stdout, buf.String())
	}

	// The gap must survive the round trip, not just the report. It is the only
	// carrier of destruction the stream never saw.
	if len(f.Gaps) != 1 || f.Gaps[0].Relation != "public.archive" || f.Gaps[0].Unexplained != 1000 {
		t.Errorf("gaps did not survive the round trip: %+v", f.Gaps)
	}
	if f.SourceID != "test" {
		t.Errorf("source_id is %q", f.SourceID)
	}
}

// A MEASURED ZERO AND AN ABSENT DENOMINATOR BOTH RENDER `"proportion": 0`.
//
// They are entirely different claims — "we measured it and it rounds to nothing"
// versus "there was nothing to measure with" — and JSON alone cannot tell them
// apart, which is why proportion_known and proportion_coverage exist. A consumer
// that read proportion without them would treat a stream with no catalog as a
// database in perfect health.
//
// The two halves are asserted together, in the same test, because the failure
// mode is that they stop DIFFERING.
func TestAMeasuredZeroIsDistinguishableFromAnAbsentDenominator(t *testing.T) {
	// 2 rows of 100,000 is 0.00002, which rounds to zero at the three decimal
	// places the feature set keeps. Measured, and known.
	measured := run(t, deletes(2, "public.orders"), "-json", "-sizes-counted", "-sizes", sizesFile(t, `{"public.orders":100000}`))
	// No -sizes at all: no denominator exists.
	absent := run(t, deletes(2, "public.orders"), "-json")

	var m, a rules.Finding
	if err := json.Unmarshal([]byte(measured.stdout), &m); err != nil {
		t.Fatalf("measured: %v", err)
	}
	if err := json.Unmarshal([]byte(absent.stdout), &a); err != nil {
		t.Fatalf("absent: %v", err)
	}

	if m.Proportion != 0 || a.Proportion != 0 {
		t.Fatalf("the premise no longer holds: proportions are %v and %v; this test is about the case where they AGREE",
			m.Proportion, a.Proportion)
	}
	if !m.ProportionKnown {
		t.Errorf("a measured zero is reported as unknown")
	}
	if a.ProportionKnown {
		t.Errorf("an absent denominator is reported as known")
	}
	if m.ProportionCoverage != 1 || a.ProportionCoverage != 0 {
		t.Errorf("coverage is %v and %v; a consumer cannot tell how much of the window resolved",
			m.ProportionCoverage, a.ProportionCoverage)
	}

	// The same distinction per relation, which is what a report actually shows.
	if len(m.Tables) != 1 || !m.Tables[0].SizeKnown || m.Tables[0].TableSize != 100000 {
		t.Errorf("the measured relation lost its denominator: %+v", m.Tables)
	}
	if len(a.Tables) != 1 || a.Tables[0].SizeKnown || a.Tables[0].TableSize != 0 {
		t.Errorf("an unresolved denominator is not distinguishable from an empty table: %+v", a.Tables)
	}

	// And the verdicts differ, which is the consequence that matters: one is
	// safe to ignore, the other is not.
	if m.Verdict != rules.VerdictBelowThreshold || a.Verdict != rules.VerdictUndecidable {
		t.Errorf("verdicts are %q and %q", m.Verdict, a.Verdict)
	}
	if measured.exit != 0 || absent.exit != 3 {
		t.Errorf("exit codes are %d and %d, want 0 and 3", measured.exit, absent.exit)
	}
}

// THE OBSERVED SPAN IS WHAT THE RECOVERY SIDE CONSUMES, AND IT IS ATTACHED BY A
// SEPARATE CALL THAT NOTHING ELSE WOULD MISS.
//
// The rule stage judges a feature set, which has already discarded the individual
// transactions, so the CLI has to hand the envelopes back. Drop that one call and
// every finding still renders, still exits correctly and still round-trips — it
// simply stops carrying the xid, log position and commit time a recovery operator
// works in. A missing test here is a missing product feature nobody notices.
//
// The envelopes are delivered OUT OF COMMIT ORDER on purpose. The span is a claim
// about commit order, and reading slice position instead would report a different
// first transaction on a shuffled replay.
func TestTheObservedSpanIsCarriedAndReadInCommitOrder(t *testing.T) {
	first := tx(1, rows(evidence.OpDelete, "public.orders", 2, 1)...)
	middle := tx(2, change(1, evidence.OpInsert, "public.notes", 1))
	last := tx(3, rows(evidence.OpDelete, "public.invoices", 2, 1)...)

	shuffled := ndjson(t, last, middle, first)
	r := run(t, shuffled, "-json")

	var f rules.Finding
	if err := json.Unmarshal([]byte(r.stdout), &f); err != nil {
		t.Fatalf("%v\n%s", err, r.stdout)
	}
	if f.Observed == nil {
		t.Fatal("the finding carries no observed span; recovery has nothing to consume")
	}
	if f.Observed.Transactions != 2 {
		t.Errorf("destructive_transactions is %d, want 2 — the insert-only transaction must not count",
			f.Observed.Transactions)
	}
	if f.Observed.FirstDestructive == nil || f.Observed.FirstDestructive.CommitPosition != first.Commit.Raw {
		t.Errorf("first destructive is %+v, want commit %s — the span was read in delivery order",
			f.Observed.FirstDestructive, first.Commit.Raw)
	}
	if f.Observed.LastDestructive == nil || f.Observed.LastDestructive.CommitPosition != last.Commit.Raw {
		t.Errorf("last destructive is %+v, want commit %s", f.Observed.LastDestructive, last.Commit.Raw)
	}
	if got := f.Observed.FirstDestructive.CommitTime; got != first.CommitTime.String() {
		t.Errorf("commit time is %q, want %q", got, first.CommitTime.String())
	}
	if got := f.Observed.FirstDestructive.TransactionRef; got != first.TransactionRef {
		t.Errorf("transaction ref is %q, want %q", got, first.TransactionRef)
	}
	if len(f.Observed.EvidenceIDs) != 2 {
		t.Errorf("evidence_ids has %d entries, want 2: %v", len(f.Observed.EvidenceIDs), f.Observed.EvidenceIDs)
	}

	// And the report says it in the words that guard the natural misreading.
	report := run(t, shuffled)
	if !strings.Contains(report.stdout, "destruction observed in 2 transaction(s)") {
		t.Errorf("the report does not carry the observed span:\n%s", report.stdout)
	}
	if !strings.Contains(report.stdout, "not where it began") {
		t.Errorf("the report does not disclaim the onset estimate it cannot make:\n%s", report.stdout)
	}

	// A window that destroyed nothing has no span, and the field is ABSENT rather
	// than a zero-valued block claiming zero transactions at position "".
	quiet := run(t, ndjson(t, middle), "-json")
	var q rules.Finding
	if err := json.Unmarshal([]byte(quiet.stdout), &q); err != nil {
		t.Fatalf("%v\n%s", err, quiet.stdout)
	}
	if q.Observed != nil {
		t.Errorf("a window with no destruction carries an observed span: %+v", q.Observed)
	}
	if strings.Contains(quiet.stdout, `"observed"`) {
		t.Errorf("the observed key is present rather than omitted:\n%s", quiet.stdout)
	}
}

// The report and the JSON are two renderings of ONE finding and must not
// disagree. Cheap to check, and the alternative is a divergence nobody sees
// because no one reads both.
func TestTheReportAndTheJSONAgree(t *testing.T) {
	stdin := deletes(2, "public.orders")
	sizes := sizesFile(t, `{"public.orders":3}`)

	report := run(t, stdin, "-sizes", sizes)
	asJSON := run(t, stdin, "-json", "-sizes", sizes)
	if report.exit != asJSON.exit {
		t.Errorf("exit %d as a report and %d as json", report.exit, asJSON.exit)
	}

	var f rules.Finding
	if err := json.Unmarshal([]byte(asJSON.stdout), &f); err != nil {
		t.Fatalf("%v", err)
	}
	if !strings.Contains(report.stdout, f.Explanation) {
		t.Errorf("the report does not carry the json explanation %q:\n%s", f.Explanation, report.stdout)
	}
	if !strings.Contains(report.stdout, f.FindingID) {
		t.Errorf("the report does not carry the finding id %q", f.FindingID)
	}
}

// --- 6. an empty input is refused ------------------------------------------

// A verdict over nothing is not a verdict. The failure this guards is not the
// exit code but the SENTENCE: "no finding" over an empty stream is a claim that
// the database was quiet, and it is indistinguishable from a broken pipe, an
// empty capture file, or a misconfigured slot.
func TestAnEmptyInputIsRefusedRatherThanReportedAsNoFinding(t *testing.T) {
	for _, name := range []string{"nothing at all", "blank lines only"} {
		stdin := ""
		if name == "blank lines only" {
			stdin = "\n\n   \n"
		}
		t.Run(name, func(t *testing.T) {
			for _, args := range [][]string{nil, {"-json"}} {
				r := run(t, stdin, args...)
				if r.exit != 1 {
					t.Errorf("%v: exit %d, want 1", args, r.exit)
				}
				if !strings.Contains(r.stderr, "a verdict over nothing is not a verdict") {
					t.Errorf("%v: the refusal does not state its reason:\n%s", args, r.stderr)
				}
				if strings.Contains(r.stdout, "no finding") || strings.Contains(r.stdout, "no_destruction") {
					t.Errorf("%v: an empty input was reported as a verdict:\n%s", args, r.stdout)
				}
			}
		})
	}
}

// --- 7. replay determinism and identity ------------------------------------

// The repo's fitness function, at the level a customer actually sees it: the same
// evidence and the same ruleset produce byte-identical output. Everything in the
// pipeline that reaches for a clock, a map iteration order or a random value
// fails here.
func TestTheSameEvidenceReplaysToTheSameBytes(t *testing.T) {
	stdin := ndjson(t,
		tx(1, rows(evidence.OpDelete, "public.orders", 3, 1)...),
		tx(2, rows(evidence.OpDelete, "public.invoices", 2, 1)...),
		tx(3, rows(evidence.OpInsert, "public.orders", 1, 900)...))
	before := sizesFile(t, `{"public.orders":10,"public.invoices":4,"public.archive":50}`)
	after := sizesFile(t, `{"public.orders":8,"public.invoices":2,"public.archive":0}`)

	first := run(t, stdin, "-json", "-source", "test", "-sizes", before, "-sizes-after", after)
	for i := 0; i < 3; i++ {
		again := run(t, stdin, "-json", "-source", "test", "-sizes", before, "-sizes-after", after)
		if again.stdout != first.stdout {
			t.Fatalf("run %d differs from the first:\n--- first ---\n%s\n--- again ---\n%s", i+2, first.stdout, again.stdout)
		}
		if again.exit != first.exit {
			t.Fatalf("run %d exited %d, first exited %d", i+2, again.exit, first.exit)
		}
	}
}

// The same destruction on two databases is two findings. Without the source in
// the hash they would deduplicate against each other.
func TestTheSourceIDChangesTheFindingID(t *testing.T) {
	// The same window, stamped by two databases. It used to be one window and
	// two -source flags, which tested that the flag renames the evidence --
	// the behaviour oneSource removed.
	stdin := deletes(2, "public.orders")
	other := regexp.MustCompile(`"source_id":\s*"test"`).ReplaceAllString(stdin, `"source_id":"db2"`)
	if other == stdin {
		t.Fatal("the fixture is not stamped \"test\", so nothing was re-stamped and this compares a window with itself")
	}
	sizes := sizesFile(t, `{"public.orders":3}`)

	a := run(t, stdin, "-json", "-sizes", sizes)
	b := run(t, other, "-json", "-sizes", sizes)

	var fa, fb rules.Finding
	if err := json.Unmarshal([]byte(a.stdout), &fa); err != nil {
		t.Fatalf("%v", err)
	}
	if err := json.Unmarshal([]byte(b.stdout), &fb); err != nil {
		t.Fatalf("%v", err)
	}
	if fa.FindingID == "" || fa.FindingID == fb.FindingID {
		t.Errorf("two sources produced finding id %q and %q", fa.FindingID, fb.FindingID)
	}
}

// --- what this suite deliberately does NOT pin ------------------------------
//
// Stated because a coverage figure invites the reader to assume the largest
// possible scope. Each line below is a mutation that was applied to
// cmd/quell/main.go and SURVIVED the whole suite, together with why.
//
//   - The two snapshot sequence numbers (1 and 2) may be collapsed to the same
//     value with no observable effect. enrich.Snapshot.Sequence has zero readers
//     in the tree — `grep -rn '\.Sequence' internal/` finds none — so nothing can
//     tell the two apart. Unpinnable from here rather than untested: it is a
//     field carried for a consumer that does not exist yet.
//
//   - The `if n, ok := before[rel]; ok` guard in removedPerRelation may be
//     dropped for a bare map read. Its only effect is on a relation absent from
//     the before-sizes, and every such relation resolves to enrich.Unknown, which
//     Collapses filters out before any consumer sees it. Equivalent through this
//     surface. See TestATruncatedRelationWithNoBeforeSizeClaimsNoGap for why the
//     guard is still worth keeping.
//
//   - enrich.Collapses may be dropped, passing the whole Compare result through.
//     rules.EvaluateWithEnrichment filters non-collapse deltas itself, on purpose
//     and with a comment saying so. The redundancy is deliberate defence, and a
//     test that pinned it here would pin the belt while the braces do the work.
//
// One statement is uncovered, and it is the only one: the `fail` inside the
// -json encoder's error branch, reached only when writing to stdout fails. It is
// not reachable from a test — a closed stdout delivers SIGPIPE and kills the
// process before the branch runs — so it is labelled here rather than covered by
// something that pretends to.
//
// Not covered at all, and not coverable from a CLI test: any behaviour that needs
// a live PostgreSQL. The CLI reads recorded evidence by design, so there is no
// connection to fake — which is the property that makes the rest of this file
// possible.

// --- 8. the tunable ---------------------------------------------------------

// -proportion-threshold must reach the rule stage. A flag that is parsed and then
// not passed through is invisible to every test that does not set it, and this is
// the one value the design says a design partner will re-fit.
func TestTheProportionThresholdFlagReachesTheRuleStage(t *testing.T) {
	stdin := deletes(2, "public.orders")
	sizes := sizesFile(t, `{"public.orders":100}`) // 2%

	def := run(t, stdin, "-sizes-counted", "-sizes", sizes)
	if def.exit != 0 {
		t.Fatalf("at the default threshold, 2%% should not be a finding; exit %d\n%s", def.exit, def.stdout)
	}

	low := run(t, stdin, "-sizes-counted", "-sizes", sizes, "-proportion-threshold", "0.01")
	if low.exit != 2 {
		t.Errorf("with -proportion-threshold 0.01, 2%% must be a finding; exit %d\n%s", low.exit, low.stdout)
	}

	high := run(t, stdin, "-sizes-counted", "-sizes", sizesFile(t, `{"public.orders":3}`), "-proportion-threshold", "0.99")
	if high.exit != 0 {
		t.Errorf("with -proportion-threshold 0.99, 66.7%% must not be a finding; exit %d\n%s", high.exit, high.stdout)
	}
}

// THE LEDGER RECORDS EVERYTHING; THE VERDICT IS ABOUT A WINDOW.
//
// Reading the whole ledger back judges every window at once. Measured in the
// demo when this was first written: beat 3 evaluated beat 2's 287 benign
// transactions together with the destructive one, called a reload an
// explanation for part of it, and dropped the finding from HIGH to MEDIUM.
//
// Two runs against one ledger: the second must judge only what it was given,
// while the record keeps both.
func TestTheLedgerAccumulatesButTheVerdictDoesNot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "evidence.ndjson")
	sizes := sizesFile(t, `{"public.orders":100,"public.audit":100}`)

	// A quiet window first: two deletions, nowhere near the threshold.
	quiet := ndjson(t, tx(1, rows(evidence.OpDelete, "public.audit", 2, 1)...))
	first := run(t, quiet, "-sizes-counted", "-sizes", sizes, "-ledger", path)
	if first.exit != 0 {
		t.Fatalf("the quiet window exited %d:\nstdout: %s\nstderr: %s", first.exit, first.stdout, first.stderr)
	}

	// Then a destructive one, against the SAME ledger.
	destructive := ndjson(t, tx(2, rows(evidence.OpDelete, "public.orders", 95, 1)...))
	second := run(t, destructive, "-sizes-counted", "-sizes", sizes, "-ledger", path)

	if second.exit != 2 {
		t.Fatalf("the destructive window exited %d, want 2 (a finding): %s\n%s",
			second.exit, second.stdout, second.stderr)
	}
	if !strings.Contains(second.stdout, "95 rows deleted") {
		t.Errorf("the second verdict counted transactions from the first window; "+
			"a verdict is about a window and the record is about everything:\n%s", second.stdout)
	}

	// And the record holds both, which is the half that must accumulate.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the ledger: %v", err)
	}
	lines := strings.Count(strings.TrimRight(string(raw), "\n"), "\n") + 1
	if lines != 2 {
		t.Errorf("the ledger holds %d transaction(s) after two windows, want 2", lines)
	}
	if !strings.Contains(second.stderr, "2 transaction(s) on the record") {
		t.Errorf("the run did not report the size of the record: %q", second.stderr)
	}
}

// A ledger that loses evidence between Accept and read-back must fail loudly,
// not produce a shorter verdict — a finding computed over the difference is a
// measurement of what survived.
func TestEveryTransactionIsReadBackFromTheLedger(t *testing.T) {
	path := filepath.Join(t.TempDir(), "evidence.ndjson")
	sizes := sizesFile(t, `{"public.orders":100}`)

	r := run(t, ndjson(t, tx(1, rows(evidence.OpDelete, "public.orders", 4, 1)...)),
		"-sizes-counted", "-sizes", sizes, "-ledger", path)
	if r.exit != 0 {
		t.Fatalf("exit %d: %s\n%s", r.exit, r.stdout, r.stderr)
	}
	if !strings.Contains(r.stdout, "4 rows deleted") {
		t.Errorf("the verdict did not describe the evidence read back:\n%s", r.stdout)
	}
}

// SIGNAL DELIVERY, AT THE COMMAND RATHER THAN THE FUNCTION.
//
// An outside review found that -signal had no test at any level: internal/signal
// was well covered, but removing the emitSignal call from main() left every test
// green. These run the built binary.

func readFixture(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "testdata", "corpus", name))
	if err != nil {
		t.Fatalf("reading fixture: %v", err)
	}
	return string(b)
}

func TestSignalFlagWritesTheSignal(t *testing.T) {
	dir := t.TempDir()
	limits := filepath.Join(dir, "limits.json")
	if err := os.WriteFile(limits, []byte(`{"billing.usage_events": 500}`), 0o644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "signal.json")

	// 2 is the finding code, not a failure. Only 1 is a crash.
	r := run(t, readFixture(t, "ben-08-purge-unbatched.ndjson"), "-limits", limits, "-signal", out)
	if r.exit != 2 {
		t.Fatalf("expected the finding exit code 2, got %d\nstderr: %s", r.exit, r.stderr)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("no signal was written: %v", err)
	}
	if !strings.Contains(string(b), "quell.bulk_deletion") {
		t.Errorf("signal does not name the detector:\n%s", b)
	}
}

// The contract is that absence IS the signal. That only holds if absence is
// actually absence: a consumer polling a fixed path reads whatever is there as
// current, so a quiet run that leaves the previous run's alert standing reports
// an old event as a new one.
func TestAQuietRunDoesNotLeaveThePreviousSignalStanding(t *testing.T) {
	dir := t.TempDir()
	limits := filepath.Join(dir, "limits.json")
	if err := os.WriteFile(limits, []byte(`{"billing.usage_events": 500}`), 0o644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "signal.json")

	if r := run(t, readFixture(t, "ben-08-purge-unbatched.ndjson"), "-limits", limits, "-signal", out); r.exit != 2 {
		t.Fatalf("first run exited %d, expected the finding code 2\nstderr: %s", r.exit, r.stderr)
	}
	if _, err := os.Stat(out); err != nil {
		t.Fatalf("the first run wrote no signal, so the second proves nothing: %v", err)
	}

	// ben-11 is a full reload: destruction is explained, the verdict is
	// suppressed, and suppressed emits nothing.
	if r := run(t, readFixture(t, "ben-11-etl-reload-same-transaction.ndjson"), "-signal", out); r.exit != 0 {
		t.Fatalf("quiet run exited %d\nstderr: %s", r.exit, r.stderr)
	}
	if b, err := os.ReadFile(out); err == nil {
		t.Errorf("a run that emits no signal left the previous one in place, so a consumer\n"+
			"polling this path reads a stale alert as current:\n%s", b)
	} else if !os.IsNotExist(err) {
		t.Errorf("unexpected error checking the signal path: %v", err)
	}
}

// quell-stream can capture a transaction larger than the reader's default
// ceiling. Before the flag existed the analysis command refused it and named an
// option no flag exposed, so successfully captured evidence was unreadable.
func TestTheTransactionSizeCeilingIsReachable(t *testing.T) {
	big := readFixture(t, "ben-08-purge-unbatched.ndjson")
	line := strings.SplitN(big, "\n", 2)[0]

	tooSmall := run(t, line, "-max-transaction-bytes", "64")
	if tooSmall.exit != 1 {
		t.Errorf("a 64-byte ceiling accepted a %d-byte transaction, so the flag does nothing", len(line))
	}
	// Any code but 1 means it was READ; 1 is the only code that means refused.
	if roomy := run(t, line, "-max-transaction-bytes", "16777216"); roomy.exit == 1 {
		t.Errorf("a 16 MiB ceiling rejected a %d-byte transaction\nstderr: %s", len(line), roomy.stderr)
	}
}

// THE SECOND DETECTOR, THROUGH THE COMMAND.
//
// The overwrite detector's unit tests build a features.Set by hand, which
// proves the rule and not the product: EvaluateOverwrite existed for a while
// with nothing in any command calling it, so a real window of in-place
// encryption still returned "no destruction". A test that starts at envelopes
// is the only one that would have caught that.
func TestBothDetectorsRunOnOneWindow(t *testing.T) {
	dir := t.TempDir()
	sizes := filepath.Join(dir, "sizes.json")
	if err := os.WriteFile(sizes, []byte(`{"identity.users": 1000}`), 0o644); err != nil {
		t.Fatal(err)
	}
	// The customer's ceiling for this table. Without one the detector is
	// undecidable by design: from this stream a legitimate 900-row migration and
	// a 900-row encryption look identical.
	limits := filepath.Join(dir, "limits.json")
	if err := os.WriteFile(limits, []byte(`{"identity.users": {"rewritten": 100}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	sig := filepath.Join(dir, "signal.json")

	// A window that deletes nothing and rewrites 900 of 1000 rows.
	var b strings.Builder
	b.WriteString(`{"schema_version":"1","source_id":"enc","source_type":"postgresql",` +
		`"lineage":"1","transaction_ref":"100000","begin":{"raw":"0/1000","ordinal":4096},` +
		`"commit":{"raw":"0/1009","ordinal":4105},` +
		`"commit_time":"2026-08-31T02:00:00.000000Z","changes":[`)
	for i := 1; i <= 900; i++ {
		if i > 1 {
			b.WriteString(",")
		}
		k := strconv.Itoa(i)
		fmt.Fprintf(&b, `{"seq":%d,"operation":"UPDATE","schema":"identity","table":"users",`+
			`"key":{"id":"%s"},`+
			`"old":{"id":"%s","name":"alice","email":"a@x","notes":"hello"},`+
			`"new":{"id":"%s","name":"9fA2","email":"Qz71","notes":"R7f2"}}`, i-1, k, k, k)
	}
	b.WriteString(`],"actor":{"username":null,"client_addr":null}}` + "\n")

	r := run(t, b.String(), "-source", "enc", "-sizes", sizes, "-sizes-counted",
		"-limits", limits, "-signal", sig)
	// 2 is the finding code. A cron reads one number, and this window contains
	// a HIGH finding -- it exited 0 while printing one, because the status came
	// from the deletion verdict alone.
	if r.exit != 2 {
		t.Errorf("exit is %d, expected the finding code 2: a HIGH overwrite that exits 0 "+
			"tells automation there is nothing to look at\nstderr: %s", r.exit, r.stderr)
	}
	if !strings.Contains(r.stdout, "with nothing deleted") {
		t.Errorf("the command reported no rewrite on a window that replaced 90%% of a table:\n%s", r.stdout)
	}
	if !strings.Contains(r.stdout, "nothing destroyed") {
		t.Errorf("the deletion detector should report nothing destroyed on this window:\n%s", r.stdout)
	}

	// The overwrite signal is written beside the first, not over it.
	owSig := filepath.Join(dir, "signal.overwrite.json")
	raw, err := os.ReadFile(owSig)
	if err != nil {
		t.Fatalf("no overwrite signal was written: %v", err)
	}
	for _, want := range []string{"quell.bulk_overwrite", "identity.users", `"confidence": 1`} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("the overwrite signal does not carry %q:\n%s", want, raw)
		}
	}
}

// Two detectors emit two documents, and two indented documents concatenated is
// not JSON. NDJSON is, and a consumer that decodes a single value still reads
// the first.
func TestJSONOutputIsValidWithTwoDetectors(t *testing.T) {
	dir := t.TempDir()
	sizes := filepath.Join(dir, "sizes.json")
	if err := os.WriteFile(sizes, []byte(`{"identity.users": 1000}`), 0o644); err != nil {
		t.Fatal(err)
	}
	limits := filepath.Join(dir, "limits.json")
	if err := os.WriteFile(limits, []byte(`{"identity.users": {"rewritten": 100}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	r := run(t, encryptionWindow(900), "-source", "enc", "-sizes", sizes, "-sizes-counted",
		"-limits", limits, "-json")

	lines := 0
	dec := json.NewDecoder(strings.NewReader(r.stdout))
	for {
		var f map[string]any
		err := dec.Decode(&f)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("output is not valid NDJSON after %d document(s): %v\n%s", lines, err, r.stdout)
		}
		lines++
	}
	if lines != 2 {
		t.Errorf("decoded %d documents, expected one per detector", lines)
	}
}

// emitSignal is also what clears a stale artifact, so the second detector has to
// call it unconditionally. Calling it only when it had something to say left the
// previous run's alert standing -- the defect already fixed for the first
// detector and reintroduced for the second.
func TestAQuietRunClearsTheOverwriteSignal(t *testing.T) {
	dir := t.TempDir()
	sizes := filepath.Join(dir, "sizes.json")
	if err := os.WriteFile(sizes, []byte(`{"identity.users": 1000}`), 0o644); err != nil {
		t.Fatal(err)
	}
	limits := filepath.Join(dir, "limits.json")
	if err := os.WriteFile(limits, []byte(`{"identity.users": {"rewritten": 100}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	sig := filepath.Join(dir, "s.json")
	owSig := filepath.Join(dir, "s.overwrite.json")

	run(t, encryptionWindow(900), "-source", "enc", "-sizes", sizes, "-sizes-counted",
		"-limits", limits, "-signal", sig)
	if _, err := os.Stat(owSig); err != nil {
		t.Fatalf("the first run wrote no overwrite signal, so the second proves nothing: %v", err)
	}

	// A window that rewrites nothing.
	quiet := `{"schema_version":"1","source_id":"enc","source_type":"postgresql","lineage":"1",` +
		`"transaction_ref":"2","begin":{"raw":"0/10","ordinal":16},"commit":{"raw":"0/19","ordinal":25},` +
		`"commit_time":"2026-08-31T03:00:00.000000Z","changes":[{"seq":0,"operation":"INSERT",` +
		`"schema":"identity","table":"users","key":{"id":"1"},"new":{"id":"1"}}],` +
		`"actor":{"username":null,"client_addr":null}}` + "\n"
	run(t, quiet, "-source", "enc", "-sizes", sizes, "-sizes-counted", "-limits", limits, "-signal", sig)

	if b, err := os.ReadFile(owSig); err == nil {
		t.Errorf("a run that rewrote nothing left the previous overwrite alert standing:\n%s", b)
	}
}

// encryptionWindow is one committed transaction rewriting n rows whole.
func encryptionWindow(n int) string {
	var b strings.Builder
	b.WriteString(`{"schema_version":"1","source_id":"enc","source_type":"postgresql",` +
		`"lineage":"1","transaction_ref":"100000","begin":{"raw":"0/1000","ordinal":4096},` +
		`"commit":{"raw":"0/1009","ordinal":4105},` +
		`"commit_time":"2026-08-31T02:00:00.000000Z","changes":[`)
	for i := 1; i <= n; i++ {
		if i > 1 {
			b.WriteString(",")
		}
		k := strconv.Itoa(i)
		fmt.Fprintf(&b, `{"seq":%d,"operation":"UPDATE","schema":"identity","table":"users",`+
			`"key":{"id":"%s"},`+
			`"old":{"id":"%s","name":"alice","email":"a@x","notes":"hello"},`+
			`"new":{"id":"%s","name":"9fA2","email":"Qz71","notes":"R7f2"}}`, i-1, k, k, k)
	}
	b.WriteString(`],"actor":{"username":null,"client_addr":null}}` + "\n")
	return b.String()
}

// One file declares every ceiling. A table can carry all three kinds, and a
// kind it does not carry is simply not declared: here the deletion ceiling is
// never crossed, the rewrite ceiling is, and the copy ceiling sits unused. And
// a misspelt kind is refused rather than read as "nothing declared", because
// nothing-declared is UNDECIDABLE, which looks like a gap in the evidence and
// not like a typo in a file.
func TestOneLimitsFileDeclaresEveryKind(t *testing.T) {
	dir := t.TempDir()
	sizes := filepath.Join(dir, "sizes.json")
	if err := os.WriteFile(sizes, []byte(`{"identity.users": 1000}`), 0o644); err != nil {
		t.Fatal(err)
	}
	limits := filepath.Join(dir, "limits.json")
	if err := os.WriteFile(limits, []byte(`{"identity.users": {"deleted": 5000, "rewritten": 100, "copied": 10}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	r := run(t, encryptionWindow(200), "-source", "enc", "-sizes", sizes, "-sizes-counted", "-limits", limits, "-json")
	if r.exit != 2 {
		t.Fatalf("exit %d, want 2 (a finding); stderr:\n%s", r.exit, r.stderr)
	}
	if !strings.Contains(r.stdout, `"quell.bulk_overwrite"`) || !strings.Contains(r.stdout, `identity.users=100`) {
		t.Errorf("the rewrite ceiling in the shared file did not decide the overwrite finding:\n%s", r.stdout)
	}

	typo := filepath.Join(dir, "typo.json")
	if err := os.WriteFile(typo, []byte(`{"identity.users": {"rewriten": 100}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	r = run(t, encryptionWindow(200), "-source", "enc", "-sizes", sizes, "-sizes-counted", "-limits", typo, "-json")
	if r.exit == 0 || r.exit == 2 || r.exit == 3 || !strings.Contains(r.stderr, "rewriten") {
		t.Errorf("a misspelt kind was read as nothing declared: exit %d, stderr:\n%s", r.exit, r.stderr)
	}
}

// The source is read from the evidence, and -source asserts it. Two databases
// in one input are refused rather than judged as one; a flag that disagrees
// with the evidence is refused rather than believed; and with no flag at all
// the finding still names the database, because the evidence does.
func TestTheSourceComesFromTheEvidence(t *testing.T) {
	dir := t.TempDir()
	sizes := filepath.Join(dir, "sizes.json")
	if err := os.WriteFile(sizes, []byte(`{"identity.users": 1000}`), 0o644); err != nil {
		t.Fatal(err)
	}
	one := encryptionWindow(3)

	r := run(t, one, "-sizes", sizes, "-sizes-counted", "-json")
	// 1 is the refusal code; 3 here is the overwrite detector saying it has no
	// ceiling, which is the run working. What matters is the name on the finding.
	if r.exit == 1 || !strings.Contains(r.stdout, `"source_id":"enc"`) {
		t.Errorf("with no -source the finding should still name the evidence's source: exit %d\n%s%s", r.exit, r.stdout, r.stderr)
	}

	r = run(t, one, "-source", "other", "-sizes", sizes, "-sizes-counted", "-json")
	if r.exit != 1 || !strings.Contains(r.stderr, `"other"`) || !strings.Contains(r.stderr, `"enc"`) {
		t.Errorf("a -source that disagrees with the evidence was believed: exit %d, stderr:\n%s", r.exit, r.stderr)
	}

	two := one + strings.Replace(strings.Replace(one, `"source_id":"enc"`, `"source_id":"enc2"`, 1),
		`"transaction_ref":"100000"`, `"transaction_ref":"100001"`, 1)
	r = run(t, two, "-sizes", sizes, "-sizes-counted", "-json")
	if r.exit != 1 || !strings.Contains(r.stderr, `"enc"`) || !strings.Contains(r.stderr, `"enc2"`) {
		t.Errorf("evidence from two sources was judged as one: exit %d, stderr:\n%s", r.exit, r.stderr)
	}
}

// Every finding says which rule closed the window it was judged over, because
// a ceiling is rows per window and the number means nothing without the
// window. The direct path is the whole input; the bus path is an idle gap.
func TestTheWindowSaysWhatClosedIt(t *testing.T) {
	if got := windowClosedBy(false, 2*time.Second); got != "end of input" {
		t.Errorf("direct path: %q", got)
	}
	if got := windowClosedBy(true, 2*time.Second); got != "idle 2s" {
		t.Errorf("bus path: %q", got)
	}

	dir := t.TempDir()
	sizes := filepath.Join(dir, "sizes.json")
	if err := os.WriteFile(sizes, []byte(`{"identity.users": 1000}`), 0o644); err != nil {
		t.Fatal(err)
	}
	r := run(t, encryptionWindow(3), "-sizes", sizes, "-sizes-counted", "-json")
	lines := strings.Split(strings.TrimSpace(r.stdout), "\n")
	if len(lines) < 2 {
		t.Fatalf("expected one finding per detector on stdout, got %d line(s):\n%s%s", len(lines), r.stdout, r.stderr)
	}
	for _, l := range lines {
		if !strings.Contains(l, `"window_closed_by":"end of input"`) {
			t.Errorf("a finding does not say what closed its window:\n%s", l)
		}
	}
}

// A content analyser's verdict reaches the finding, and only ENCRYPTED does.
// The whole value is the first case: no ceiling is declared, so without the
// verdict the detector can only say it cannot judge.
func TestAnEncryptionVerdictRaisesWithoutAnyCeiling(t *testing.T) {
	dir := t.TempDir()
	sizes := filepath.Join(dir, "sizes.json")
	if err := os.WriteFile(sizes, []byte(`{"identity.users": 1000}`), 0o644); err != nil {
		t.Fatal(err)
	}
	win := encryptionWindow(200)

	// Without a verdict: undecidable, because nothing declared a ceiling.
	r := run(t, win, "-sizes", sizes, "-sizes-counted", "-json")
	if r.exit != 3 {
		t.Fatalf("precondition: with no ceiling and no verdict this is undecidable (exit 3), got %d\n%s", r.exit, r.stderr)
	}

	verdicts := filepath.Join(dir, "enc.json")
	if err := os.WriteFile(verdicts, []byte(
		`[{"relation":"identity.users","column":"notes","rows":200,"classification":"ENCRYPTED"}]`), 0o644); err != nil {
		t.Fatal(err)
	}
	r = run(t, win, "-sizes", sizes, "-sizes-counted", "-encryption", verdicts, "-json")
	if r.exit != 2 {
		t.Fatalf("an encryption verdict did not raise a finding: exit %d\n%s%s", r.exit, r.stdout, r.stderr)
	}
	for _, want := range []string{`"quell.bulk_overwrite"`, "identity.users.notes", "encrypted", `"content-analysis"`} {
		if !strings.Contains(r.stdout, want) {
			t.Errorf("the finding does not carry %q:\n%s", want, r.stdout)
		}
	}

	// Anything other than ENCRYPTED changes nothing at all.
	quiet := filepath.Join(dir, "quiet.json")
	if err := os.WriteFile(quiet, []byte(
		`[{"relation":"identity.users","column":"notes","rows":200,"classification":"NOT_ENCRYPTED"},
		  {"relation":"identity.users","column":"other","rows":200,"classification":"INCONCLUSIVE"}]`), 0o644); err != nil {
		t.Fatal(err)
	}
	r = run(t, win, "-sizes", sizes, "-sizes-counted", "-encryption", quiet, "-json")
	if r.exit != 3 {
		t.Errorf("a 'not encrypted' verdict changed the verdict: exit %d\n%s", r.exit, r.stdout)
	}
}

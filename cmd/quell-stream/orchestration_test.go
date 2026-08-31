// Tests that exercise main() rather than the helpers it calls.
//
// An outside review found that the coverage-gap reporter was tested only by
// calling retentionLine directly: deleting the production call would have left
// every test green. These build the command and run it, so the call site itself
// is under test.
package main_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// Built lazily rather than in TestMain. A TestMain here would compile the
// command on every run of this package's suite, including runs that select only
// the millisecond-scale cancellation tests beside it -- adding CPU contention to
// exactly the tests least able to absorb it.
var (
	buildOnce    sync.Once
	streamBinary string
	buildErr     error
)

func binaryPath(t *testing.T) string {
	t.Helper()
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "quell-stream-cli-test")
		if err != nil {
			buildErr = err
			return
		}
		streamBinary = filepath.Join(dir, "quell-stream")
		build := exec.Command("go", "build", "-o", streamBinary, ".")
		build.Stderr = os.Stderr
		buildErr = build.Run()
	})
	if buildErr != nil {
		t.Fatalf("building quell-stream: %v", buildErr)
	}
	return streamBinary
}

// A DSN nothing is listening on, so capture cannot start. This is the shape of
// the failure a missing or lost slot produces: START_REPLICATION never succeeds.
const unreachableDSN = "postgres://quell:quell@127.0.0.1:1/nonexistent?sslmode=disable&connect_timeout=1"

func runStream(t *testing.T, args ...string) (string, int) {
	t.Helper()
	cmd := exec.Command(binaryPath(t), args...)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	code := 0
	if err := cmd.Run(); err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else {
			t.Fatalf("running quell-stream: %v", err)
		}
	}
	return errb.String(), code
}

// The reason PR #188 exists is that a vanished slot must not read as quiet. A
// vanished slot also stops capture from starting -- so if retention is only
// consulted after a successful capture, the report can never explain the failure
// it was written for.
func TestRetentionIsReportedWhenCaptureCannotStart(t *testing.T) {
	stderr, code := runStream(t,
		"-dsn", unreachableDSN, "-slot", "quell_slot", "-publication", "quell_pub",
		"-ledger", filepath.Join(t.TempDir(), "ledger.ndjson"), "-attempts", "1")

	if code == 0 {
		t.Fatalf("expected a non-zero exit when capture cannot start, got 0\nstderr: %s", stderr)
	}
	if !strings.Contains(stderr, "retention:") {
		t.Errorf("capture failed without any retention statement, so a vanished slot\n"+
			"would exit silently on the very path it was written to explain\nstderr: %s", stderr)
	}
}

// -quiet suppresses progress. A coverage gap is not progress: it is the statement
// that silence from this source is no longer evidence that nothing happened.
// Reporting it only when the operator asked for commentary made the scripted
// deployment -- the quiet one -- the blindest.
//
// WHAT THIS DOES NOT PROVE, stated because the name would otherwise imply it.
// It covers -quiet on the path where capture FAILS. Moving the success-path
// reportRetention back inside the !*quiet branch is a mutation this test does
// NOT kill, because the failure-path call added alongside it still prints the
// line. Killing it needs a run where capture succeeds, which needs a live
// PostgreSQL; there is no seam to inject a connection into the built binary.
// Until that is covered by a QUELL_PG_DSN test, the success-path -quiet
// behaviour is asserted by reading the code, not by running it.
func TestQuietDoesNotSuppressTheRetentionStatementWhenCaptureFails(t *testing.T) {
	stderr, _ := runStream(t, "-quiet",
		"-dsn", unreachableDSN, "-slot", "quell_slot", "-publication", "quell_pub",
		"-ledger", filepath.Join(t.TempDir(), "ledger.ndjson"), "-attempts", "1")

	if !strings.Contains(stderr, "retention:") {
		t.Errorf("-quiet suppressed the retention statement\nstderr: %s", stderr)
	}
	if strings.Contains(stderr, "streamed ") {
		t.Errorf("-quiet should still suppress progress\nstderr: %s", stderr)
	}
}

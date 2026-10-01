package ed

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/scanfixture"
)

// The contract test: this client against ED's published server. The
// encoding here is written by hand, so this is what proves it matches the
// proto -- and run against every ED commit Dependabot proposes, it is what
// notices when ED changes.
//
//	bash scripts/ed-server.sh start "$DIR"
//	QUELL_ED_ADDR=127.0.0.1:50051 QUELL_ED_DIR="$DIR" go test ./internal/ed -run Live
func liveClient(t *testing.T) (*Client, string) {
	t.Helper()
	addr, dir := os.Getenv("QUELL_ED_ADDR"), os.Getenv("QUELL_ED_DIR")
	if addr == "" || dir == "" {
		t.Skip("QUELL_ED_ADDR and QUELL_ED_DIR are not set; this test needs scripts/ed-server.sh")
	}
	c, err := New(addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := c.HealthCheck(ctx); err != nil {
		t.Fatalf("the server at %s is not answering: %v", addr, err)
	}
	return c, dir
}

func TestLiveCorruptionChecksIntactAndDamagedContent(t *testing.T) {
	c, dir := liveClient(t)
	for _, tc := range []struct {
		name    string
		data    []byte
		corrupt bool
	}{
		{"intact", scanfixture.Gzip(), false},
		{"damaged", scanfixture.CorruptedGzip(), true},
		{"unsupported", []byte{0, 1, 2, 3}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := analyze(t, c, writeFile(t, dir, tc.data), Parameters{EnableCorruptionDetection: true, MaxCorruptionRead: 1 << 20})
			if (r.Classification == Corrupt) != tc.corrupt {
				t.Fatalf("got %s, want corrupt=%v: %s", r.Classification, tc.corrupt, r.ReportJSON)
			}
			if r.Classification == Error || r.Classification == FileNotFound || r.Classification == Unspecified {
				t.Fatalf("analysis did not complete: %+v", r)
			}
		})
	}
}

func writeFile(t *testing.T, dir string, data []byte) string {
	t.Helper()
	f, err := os.CreateTemp(dir, "live-*.bin")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(f.Name()) })
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	abs, err := filepath.Abs(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	return abs
}

func analyze(t *testing.T, c *Client, path string, p Parameters) Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	r, err := c.AnalyzeFile(ctx, path, p)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// POSITIVE. Ciphertext-shaped bytes of the size quell-classify sends.
func TestLiveRandomBytesAreEncrypted(t *testing.T) {
	c, dir := liveClient(t)
	data := make([]byte, 64<<10)
	rand.Read(data)
	r := analyze(t, c, writeFile(t, dir, data), Parameters{CSThreshold: 2048})
	if r.Classification != Encrypted {
		t.Fatalf("64 KB of random bytes: %s (%s)", r.Classification, r.ReportJSON)
	}
	if e := r.NormalisedEntropy(); e < 99 {
		t.Errorf("normalised entropy of random bytes read as %.2f%%; the report was %s", e, r.ReportJSON)
	}
}

// POSITIVE, at the floor. quell-classify sends a column from 2 KB, so ED
// must judge 2 KB when asked to -- the parameter must actually arrive.
func TestLiveTheSizeFloorIsHonoured(t *testing.T) {
	c, dir := liveClient(t)
	data := make([]byte, 3000)
	rand.Read(data)
	r := analyze(t, c, writeFile(t, dir, data), Parameters{CSThreshold: 2048})
	if r.Classification != Encrypted {
		t.Fatalf("3,000 random bytes with cs_threshold=2048: %s (%s)", r.Classification, r.ReportJSON)
	}
}

// NEGATIVE. Ordinary text of the same size.
func TestLiveProseIsNotEncrypted(t *testing.T) {
	c, dir := liveClient(t)
	prose := strings.Repeat("Invoice 4471 for Acme Corp, net thirty days, paid by wire. ", 1200)
	r := analyze(t, c, writeFile(t, dir, []byte(prose)), Parameters{CSThreshold: 2048})
	// NOT_ENCRYPTED, stated -- not merely "anything but ENCRYPTED". A server
	// that could not see the file answers FILE_NOT_FOUND, and a test that
	// accepted that passed against a detector with the wrong mount.
	if r.Classification != NotEncrypted {
		t.Fatalf("prose classified %s: %s", r.Classification, r.ReportJSON)
	}
}

// ERROR. A path the server cannot see -- a missing file, or a directory that
// was not mounted -- comes back as FILE_NOT_FOUND, not as a verdict.
func TestLiveAMissingFileIsNotAVerdict(t *testing.T) {
	c, dir := liveClient(t)
	r := analyze(t, c, filepath.Join(dir, "no-such-file.bin"), Parameters{})
	if r.Classification != FileNotFound {
		t.Fatalf("a missing file: %s", r.Classification)
	}
	if r.ErrorMessage == "" {
		t.Error("FILE_NOT_FOUND carried no error message")
	}
}

// ERROR. A deadline too short to analyse within is the server's structured
// timeout, not a hang.
func TestLiveADeadlineIsHonoured(t *testing.T) {
	c, dir := liveClient(t)
	data := make([]byte, 64<<10)
	rand.Read(data)
	path := writeFile(t, dir, data)
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	start := time.Now()
	// Answering inside 1ms is also allowed; what is not is any other error, or
	// taking long to give up.
	_, err := c.AnalyzeFile(ctx, path, Parameters{})
	var se *StatusError
	if err != nil && !errors.Is(err, context.DeadlineExceeded) && !(errors.As(err, &se) && se.Code == 4) {
		t.Errorf("a 1ms deadline ended as %v", err)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Errorf("a 1ms deadline took %s to give up", d)
	}
}

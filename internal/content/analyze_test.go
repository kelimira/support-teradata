package content

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/ed"
)

// fakeDetector answers from the file's contents, and records what it saw.
type fakeDetector struct {
	answer func(data []byte) ed.Classification
	err    error
	seen   []string
	cs     []int32
}

func (f *fakeDetector) AnalyzeFile(_ context.Context, path string, p ed.Parameters) (ed.Result, error) {
	f.seen = append(f.seen, path)
	f.cs = append(f.cs, p.CSThreshold)
	if f.err != nil {
		return ed.Result{}, f.err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return ed.Result{Classification: ed.FileNotFound, ErrorMessage: err.Error()}, nil
	}
	return ed.Result{Classification: f.answer(data)}, nil
}

func random(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return `\x` + hexOf(b)
}

func hexOf(b []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, 0, 2*len(b))
	for _, x := range b {
		out = append(out, digits[x>>4], digits[x&15])
	}
	return string(out)
}

func analyzer(t *testing.T, d Detector) (Analyzer, string) {
	dir := t.TempDir()
	return Analyzer{Detector: d, Dir: dir, MinBytes: 2048, MaxBytes: 65536, Timeout: time.Second}, dir
}

var rewrittenInvoices = map[string]bool{"qw.invoices": true}

// ENCRYPTED raises, and is carried with the rows and the sample flag.
// Anything else is recorded in the log line and carried nowhere.
func TestOnlyEncryptedIsCarried(t *testing.T) {
	d := &fakeDetector{answer: func(data []byte) ed.Classification {
		if strings.HasPrefix(string(data), "Invoice") {
			return ed.NotEncrypted
		}
		return ed.Encrypted
	}}
	a, _ := analyzer(t, d)
	values := map[Column][]string{
		{"qw.invoices", "memo"}: {random(4096)},
		{"qw.invoices", "note"}: {strings.Repeat("Invoice for Acme, net thirty. ", 200)},
	}
	v, err := a.Analyze(context.Background(), values, map[Column]bool{{"qw.invoices", "memo"}: true}, rewrittenInvoices)
	if err != nil {
		t.Fatal(err)
	}
	if v.Asked != 2 || len(v.Encrypted) != 1 {
		t.Fatalf("asked %d, carried %+v", v.Asked, v.Encrypted)
	}
	e := v.Encrypted[0]
	if e.Relation != "qw.invoices" || e.Column != "memo" || e.Rows != 1 || !e.Sampled {
		t.Errorf("carried %+v", e)
	}
	if v.Answers["qw.invoices.note"] != "NOT_ENCRYPTED" {
		t.Errorf("answers %v", v.Answers)
	}
	for _, cs := range d.cs {
		if cs != 2048 {
			t.Errorf("the size floor was sent as %d", cs)
		}
	}
}

// THE VALUES DO NOT OUTLIVE THE CALL. Every file written for the detector is
// gone once it has answered -- and once it has failed.
func TestNoSampleIsLeftOnDisk(t *testing.T) {
	for name, d := range map[string]*fakeDetector{
		"answered": {answer: func([]byte) ed.Classification { return ed.Encrypted }},
		"failed":   {err: errors.New("unavailable")},
	} {
		a, dir := analyzer(t, d)
		a.Analyze(context.Background(), map[Column][]string{{"qw.invoices", "memo"}: {random(4096)}}, nil, rewrittenInvoices)
		if len(d.seen) != 1 {
			t.Fatalf("%s: the detector was asked %d times", name, len(d.seen))
		}
		left, _ := os.ReadDir(dir)
		if len(left) != 0 {
			t.Errorf("%s: %d file(s) of customer values left in %s", name, len(left), dir)
		}
		if info, err := os.Stat(d.seen[0]); err == nil {
			t.Errorf("%s: %s still exists (%v)", name, d.seen[0], info.Mode())
		}
	}
}

// A detector that cannot be asked, or cannot see the directory, is an error
// and raises nothing: the window is judged as if there were no detector.
func TestADetectorThatCannotAnswerRaisesNothing(t *testing.T) {
	for name, d := range map[string]*fakeDetector{
		"unreachable": {err: errors.New("connection refused")},
		"cannot see":  {answer: func([]byte) ed.Classification { return ed.FileNotFound }},
	} {
		a, _ := analyzer(t, d)
		v, err := a.Analyze(context.Background(), map[Column][]string{{"qw.invoices", "memo"}: {random(4096)}}, nil, rewrittenInvoices)
		if err == nil {
			t.Errorf("%s: no error", name)
		}
		if len(v.Encrypted) != 0 {
			t.Errorf("%s: raised %+v", name, v.Encrypted)
		}
	}
}

// Both gates hold: a relation the window did not rewrite, and a column too
// small to judge, are never sent.
func TestTheGatesHold(t *testing.T) {
	d := &fakeDetector{answer: func([]byte) ed.Classification { return ed.Encrypted }}
	a, _ := analyzer(t, d)
	v, err := a.Analyze(context.Background(), map[Column][]string{
		{"qw.orders", "ref"}:    {random(4096)}, // not rewritten
		{"qw.invoices", "code"}: {"short"},      // too small
	}, nil, rewrittenInvoices)
	if err != nil || v.Asked != 0 || len(d.seen) != 0 {
		t.Errorf("asked %d, sent %v, err %v", v.Asked, d.seen, err)
	}
}

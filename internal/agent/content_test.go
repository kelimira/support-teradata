package agent_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/agent"
	"github.com/elastio/database-monitoring-agent/internal/ed"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

// fakeED calls a column encrypted when its sample carries a marker, and
// records how often it was asked.
type fakeED struct {
	marker []byte
	mu     sync.Mutex
	asked  int
}

func (f *fakeED) AnalyzeFile(_ context.Context, path string, p ed.Parameters) (ed.Result, error) {
	f.mu.Lock()
	if !p.EnableCorruptionDetection {
		f.asked++
	}
	f.mu.Unlock()
	data, err := os.ReadFile(path)
	if err != nil {
		return ed.Result{Classification: ed.FileNotFound, ErrorMessage: err.Error()}, nil
	}
	if bytes.Contains(data, f.marker) {
		return ed.Result{Classification: ed.Encrypted}, nil
	}
	return ed.Result{Classification: ed.NotEncrypted}, nil
}

func (f *fakeED) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.asked
}

// END TO END: a rewrite the detector calls encrypted reaches the server as
// part of the overwrite finding -- and survives a window the server refused
// the first time, whose sample was already spent. The values themselves reach
// neither the ledger nor the scratch directory once the window is judged.
func TestTheDetectorsVerdictReachesTheServer(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-14-in-place-overwrite")
	server := newFakeServer()
	server.set(func(s *fakeServer) { s.holdWindow = true })
	dialer := &fakeDialer{sizes: sizes}
	detector := &fakeED{marker: []byte("Qz71k")} // mal-14's new iban values
	scratch := t.TempDir()
	var ledgerPath string
	r := start(t, server, dialer, func(c *agent.Config) {
		ledgerPath = c.LedgerPath
		c.ContentAnalysis = &agent.ContentAnalysis{Addr: "fake", ScratchDir: scratch, Detector: detector}
		// No client retries: each refusal fails the windower's close, and
		// the next tick closes the same window again -- the case where the
		// sample has already been taken out of the collector.
		c.Client = agent.NewClient(server.URL, server.token, "test")
		c.Client.SetRetries(0, time.Millisecond)
	})
	for _, e := range envelopes {
		dialer.push(t, e)
	}
	waitFor(t, "the window to be closed, offered and refused three times", func() int { return r.server.snapshot().windowTries }, func(n int) bool { return n >= 3 })
	server.set(func(s *fakeServer) { s.holdWindow = false })
	windows := waitFor(t, "an accepted window", func() []protocol.JudgedWindow { return r.server.snapshot().windows }, func(w []protocol.JudgedWindow) bool { return len(w) == 1 })

	var f *rules.Finding
	for i := range windows[0].Findings {
		if windows[0].Findings[i].Detector == rules.DetectorBulkOverwrite {
			f = &windows[0].Findings[i]
		}
	}
	if f == nil {
		t.Fatalf("no overwrite finding: %+v", windows[0].Findings)
	}
	if len(f.Encrypted) != 1 || f.Encrypted[0].Relation != "public.accounts" || f.Encrypted[0].Column != "iban" {
		t.Errorf("the accepted finding carries %+v, want public.accounts.iban", f.Encrypted)
	}
	raised := false
	for _, c := range f.Checks {
		raised = raised || (c.Name == "content-analysis" && c.Raises)
	}
	if !raised {
		t.Errorf("the accepted finding records no content-analysis check that raised: %+v", f.Checks)
	}
	// Three data columns, asked once each: the retry reused the verdict.
	if n := detector.count(); n != 3 {
		t.Errorf("the detector was asked %d times for one window of three columns", n)
	}

	left, _ := os.ReadDir(scratch)
	if len(left) != 0 {
		t.Errorf("%d sample file(s) left in the scratch directory", len(left))
	}
	led, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(led, []byte("Qz71k")) {
		t.Error("a rewritten value reached the ledger")
	}
}

// OFF BY DEFAULT, and off means untouched: the same window without content
// analysis carries no verdict and asks nothing.
func TestWithoutContentAnalysisNothingIsAsked(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-14-in-place-overwrite")
	server := newFakeServer()
	dialer := &fakeDialer{sizes: sizes}
	r := start(t, server, dialer, nil)
	for _, e := range envelopes {
		dialer.push(t, e)
	}
	windows := waitFor(t, "an accepted window", func() []protocol.JudgedWindow { return r.server.snapshot().windows }, func(w []protocol.JudgedWindow) bool { return len(w) == 1 })
	for _, f := range windows[0].Findings {
		if len(f.Encrypted) != 0 {
			t.Errorf("%s carries encrypted columns with content analysis off", f.Detector)
		}
	}
}

// A scratch directory that cannot be made is a configuration error at start,
// not a silent loss of every verdict later.
func TestAnUnusableScratchDirectoryIsRefused(t *testing.T) {
	file := filepath.Join(t.TempDir(), "not-a-dir")
	os.WriteFile(file, nil, 0o600)
	server := newFakeServer()
	defer server.Close()
	err := agent.Run(context.Background(), agent.Config{
		ServerURL: server.URL, APIKey: server.token, Slot: "s", Publication: "p",
		LedgerPath:      filepath.Join(t.TempDir(), "ledger"),
		Dialer:          &fakeDialer{},
		ContentAnalysis: &agent.ContentAnalysis{Addr: "fake", ScratchDir: filepath.Join(file, "sub"), Detector: &fakeED{}},
	})
	if err == nil {
		t.Fatal("an unusable scratch directory was accepted")
	}
}

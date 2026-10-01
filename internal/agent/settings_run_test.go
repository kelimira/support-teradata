package agent_test

import (
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/agent"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
)

// lastSettings is what the newest heartbeat said is in force, or nil.
func lastSettings(s *fakeServer) *protocol.AppliedSettings {
	hb := s.snapshot().heartbeats
	if len(hb) == 0 {
		return nil
	}
	return hb[len(hb)-1].Settings
}

// END TO END: an idle period set in Elastio decides when the agent closes a
// window, from registration on and without a restart, and clearing it puts
// the deployed one back.
func TestAnIdlePeriodFromTheServerAppliesWithoutARestart(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-01-mass-delete")
	server := newFakeServer()
	server.set(func(s *fakeServer) {
		s.settings = &protocol.AgentSettings{Revision: 1, WindowIdleSeconds: intp(10)}
	})
	dialer := &fakeDialer{sizes: sizes}
	r := start(t, server, dialer, nil) // deployed idle: 150ms

	waitFor(t, "a heartbeat reporting revision 1", func() *protocol.AppliedSettings { return lastSettings(r.server) },
		func(a *protocol.AppliedSettings) bool {
			return a != nil && a.Revision == 1 && a.WindowIdleSeconds == 10
		})

	for _, e := range envelopes {
		dialer.push(t, e)
	}
	last := envelopes[len(envelopes)-1].Commit
	waitFor(t, "the ledger to hold the evidence", r.server.lastPosition, func(p evidence.Position) bool { return p.Ordinal == last.Ordinal })
	// Four of the deployed idle periods: under the deployment the window
	// would have closed by now, and under the setting it must not.
	time.Sleep(600 * time.Millisecond)
	if n := len(r.server.snapshot().windows); n != 0 {
		t.Fatalf("%d window(s) closed 600ms after the last commit under a 10s idle period from the server", n)
	}

	server.set(func(s *fakeServer) { s.settings = &protocol.AgentSettings{Revision: 2} })
	windows := waitFor(t, "the window to close under the deployed idle period", func() []protocol.JudgedWindow { return r.server.snapshot().windows },
		func(w []protocol.JudgedWindow) bool { return len(w) == 1 })
	if windows[0].ClosedBy != "idle 150ms" {
		t.Errorf("the window closed by %q, want the deployed \"idle 150ms\"", windows[0].ClosedBy)
	}
	waitFor(t, "a heartbeat reporting revision 2", func() *protocol.AppliedSettings { return lastSettings(r.server) },
		func(a *protocol.AppliedSettings) bool { return a != nil && a.Revision == 2 })
	if n := dialer.replicated(); n != 1 {
		t.Errorf("the stream was opened %d times; a setting must not restart it", n)
	}
}

// The sampling interval follows the setting, and the deployment again once it
// is cleared.
func TestTheSamplingIntervalFromTheServerApplies(t *testing.T) {
	_, sizes := scenario(t, "mal-01-mass-delete")
	server := newFakeServer()
	dialer := &fakeDialer{sizes: sizes}
	r := start(t, server, dialer, nil) // deployed: every 50ms
	snapshots := func() int { return len(r.server.snapshot().snapshots) }
	waitFor(t, "size samples at the deployed interval", snapshots, func(n int) bool { return n >= 3 })

	server.set(func(s *fakeServer) { s.settings = &protocol.AgentSettings{Revision: 1, SizeSampleSeconds: intp(30)} })
	waitFor(t, "a heartbeat reporting revision 1", func() *protocol.AppliedSettings { return lastSettings(r.server) },
		func(a *protocol.AppliedSettings) bool {
			return a != nil && a.Revision == 1 && a.SizeSampleSeconds == 30
		})
	n := snapshots()
	time.Sleep(500 * time.Millisecond) // ten deployed intervals
	if got := snapshots(); got > n+1 {
		t.Fatalf("%d size samples in 500ms under a 30s interval from the server", got-n)
	}

	server.set(func(s *fakeServer) { s.settings = nil })
	waitFor(t, "sampling to resume at the deployed interval", snapshots, func(got int) bool { return got >= n+3 })
}

// Turned off from Elastio, content analysis asks the detector nothing and the
// finding carries no verdict, as for an agent deployed without it.
func TestContentAnalysisTurnedOffFromTheServerAsksNothing(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-14-in-place-overwrite")
	server := newFakeServer()
	server.set(func(s *fakeServer) {
		s.settings = &protocol.AgentSettings{Revision: 1, ContentAnalysis: boolp(false)}
	})
	dialer := &fakeDialer{sizes: sizes}
	detector := &fakeED{marker: []byte("Qz71k")}
	r := start(t, server, dialer, func(c *agent.Config) {
		c.ContentAnalysis = &agent.ContentAnalysis{Addr: "fake", ScratchDir: t.TempDir(), Detector: detector}
	})
	for _, e := range envelopes {
		dialer.push(t, e)
	}
	windows := waitFor(t, "an accepted window", func() []protocol.JudgedWindow { return r.server.snapshot().windows },
		func(w []protocol.JudgedWindow) bool { return len(w) == 1 })
	for _, f := range windows[0].Findings {
		if len(f.Encrypted) != 0 {
			t.Errorf("%s carries encrypted columns with content analysis turned off", f.Detector)
		}
	}
	if n := detector.count(); n != 0 {
		t.Errorf("the detector was asked %d times with content analysis turned off", n)
	}
	a := waitFor(t, "a heartbeat", func() *protocol.AppliedSettings { return lastSettings(r.server) },
		func(a *protocol.AppliedSettings) bool { return a != nil })
	if a.ContentAnalysis || !a.ContentAnalysisAvailable {
		t.Errorf("reported content analysis %v, available %v; want off, available", a.ContentAnalysis, a.ContentAnalysisAvailable)
	}
}

// The ceiling, end to end: an agent deployed without the detector refuses a
// setting that would turn it on, says why, and holds no values.
func TestContentAnalysisCannotBeTurnedOnFromTheServer(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-14-in-place-overwrite")
	server := newFakeServer()
	server.set(func(s *fakeServer) {
		s.settings = &protocol.AgentSettings{Revision: 3, ContentAnalysis: boolp(true)}
	})
	dialer := &fakeDialer{sizes: sizes}
	r := start(t, server, dialer, nil)
	for _, e := range envelopes {
		dialer.push(t, e)
	}
	windows := waitFor(t, "an accepted window", func() []protocol.JudgedWindow { return r.server.snapshot().windows },
		func(w []protocol.JudgedWindow) bool { return len(w) == 1 })
	for _, f := range windows[0].Findings {
		if len(f.Encrypted) != 0 {
			t.Errorf("%s carries encrypted columns from an agent deployed without the detector", f.Detector)
		}
	}
	a := waitFor(t, "a heartbeat reporting revision 3", func() *protocol.AppliedSettings { return lastSettings(r.server) },
		func(a *protocol.AppliedSettings) bool { return a != nil && a.Revision == 3 })
	if a.ContentAnalysis || a.ContentAnalysisAvailable {
		t.Errorf("reported content analysis %v, available %v; want neither", a.ContentAnalysis, a.ContentAnalysisAvailable)
	}
	if len(a.Refused) != 1 || a.Refused[0].Setting != "content_analysis" {
		t.Errorf("refused %+v; want content_analysis, with the reason", a.Refused)
	}
}

// Turned off while a window is open, after its values were sampled: what was
// sampled is let go unasked. The decoder stops sampling at once, but that
// alone would still send the detector what it took before the switch.
func TestContentAnalysisTurnedOffMidWindowAsksNothing(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-14-in-place-overwrite")
	server := newFakeServer()
	dialer := &fakeDialer{sizes: sizes}
	detector := &fakeED{marker: []byte("Qz71k")}
	r := start(t, server, dialer, func(c *agent.Config) {
		c.ContentAnalysis = &agent.ContentAnalysis{Addr: "fake", ScratchDir: t.TempDir(), Detector: detector}
		c.Policy.Idle = 2 * time.Second // long enough to switch it off before the window closes
	})
	for _, e := range envelopes {
		dialer.push(t, e)
	}
	last := envelopes[len(envelopes)-1].Commit
	waitFor(t, "the ledger to hold the evidence", r.server.lastPosition, func(p evidence.Position) bool { return p.Ordinal == last.Ordinal })

	server.set(func(s *fakeServer) { s.settings = &protocol.AgentSettings{Revision: 1, ContentAnalysis: boolp(false)} })
	waitFor(t, "a heartbeat reporting it off", func() *protocol.AppliedSettings { return lastSettings(r.server) },
		func(a *protocol.AppliedSettings) bool { return a != nil && a.Revision == 1 && !a.ContentAnalysis })
	if n := len(r.server.snapshot().windows); n != 0 {
		t.Fatalf("the window closed before content analysis was turned off; the test proves nothing")
	}

	windows := waitFor(t, "an accepted window", func() []protocol.JudgedWindow { return r.server.snapshot().windows },
		func(w []protocol.JudgedWindow) bool { return len(w) == 1 })
	if n := detector.count(); n != 0 {
		t.Errorf("the detector was asked %d times about values sampled before content analysis was turned off", n)
	}
	for _, f := range windows[0].Findings {
		if len(f.Encrypted) != 0 {
			t.Errorf("%s carries encrypted columns", f.Detector)
		}
	}
}

// Off and back on before the window closes: what was sampled before the
// switch is gone, not judged. Only what arrives after it is turned back on
// could be, and here nothing does.
func TestContentAnalysisOffAndOnAgainForgetsWhatCameBefore(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-14-in-place-overwrite")
	server := newFakeServer()
	dialer := &fakeDialer{sizes: sizes}
	detector := &fakeED{marker: []byte("Qz71k")}
	r := start(t, server, dialer, func(c *agent.Config) {
		c.ContentAnalysis = &agent.ContentAnalysis{Addr: "fake", ScratchDir: t.TempDir(), Detector: detector}
		c.Policy.Idle = 3 * time.Second
	})
	for _, e := range envelopes {
		dialer.push(t, e)
	}
	last := envelopes[len(envelopes)-1].Commit
	waitFor(t, "the ledger to hold the evidence", r.server.lastPosition, func(p evidence.Position) bool { return p.Ordinal == last.Ordinal })

	server.set(func(s *fakeServer) { s.settings = &protocol.AgentSettings{Revision: 1, ContentAnalysis: boolp(false)} })
	waitFor(t, "a heartbeat reporting it off", func() *protocol.AppliedSettings { return lastSettings(r.server) },
		func(a *protocol.AppliedSettings) bool { return a != nil && a.Revision == 1 })
	server.set(func(s *fakeServer) { s.settings = &protocol.AgentSettings{Revision: 2} })
	waitFor(t, "a heartbeat reporting it on again", func() *protocol.AppliedSettings { return lastSettings(r.server) },
		func(a *protocol.AppliedSettings) bool { return a != nil && a.Revision == 2 && a.ContentAnalysis })
	if n := len(r.server.snapshot().windows); n != 0 {
		t.Fatalf("the window closed before the switch; the test proves nothing")
	}

	windows := waitFor(t, "an accepted window", func() []protocol.JudgedWindow { return r.server.snapshot().windows },
		func(w []protocol.JudgedWindow) bool { return len(w) == 1 })
	if n := detector.count(); n != 0 {
		t.Errorf("the detector was asked %d times about values sampled before content analysis was turned off", n)
	}
	for _, f := range windows[0].Findings {
		if len(f.Encrypted) != 0 {
			t.Errorf("%s carries encrypted columns from before the switch", f.Detector)
		}
	}
}

// A window judged while content analysis was on, refused by the server, and
// retried after it was turned off, is retried without the verdict.
func TestARetriedWindowDropsItsVerdictOnceContentAnalysisIsOff(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-14-in-place-overwrite")
	server := newFakeServer()
	server.set(func(s *fakeServer) { s.holdWindow = true })
	dialer := &fakeDialer{sizes: sizes}
	detector := &fakeED{marker: []byte("Qz71k")}
	r := start(t, server, dialer, func(c *agent.Config) {
		c.ContentAnalysis = &agent.ContentAnalysis{Addr: "fake", ScratchDir: t.TempDir(), Detector: detector}
		c.Client = agent.NewClient(server.URL, server.token, "test")
		c.Client.SetRetries(0, time.Millisecond)
	})
	for _, e := range envelopes {
		dialer.push(t, e)
	}
	waitFor(t, "the window to be judged and refused", func() int { return r.server.snapshot().windowTries }, func(n int) bool { return n >= 2 })
	if detector.count() == 0 {
		t.Fatal("the detector was never asked while content analysis was on; the test proves nothing")
	}

	server.set(func(s *fakeServer) { s.settings = &protocol.AgentSettings{Revision: 1, ContentAnalysis: boolp(false)} })
	waitFor(t, "a heartbeat reporting it off", func() *protocol.AppliedSettings { return lastSettings(r.server) },
		func(a *protocol.AppliedSettings) bool { return a != nil && a.Revision == 1 && !a.ContentAnalysis })
	server.set(func(s *fakeServer) { s.holdWindow = false })
	windows := waitFor(t, "an accepted window", func() []protocol.JudgedWindow { return r.server.snapshot().windows },
		func(w []protocol.JudgedWindow) bool { return len(w) == 1 })
	for _, f := range windows[0].Findings {
		if len(f.Encrypted) != 0 {
			t.Errorf("%s still carries the verdict from before content analysis was turned off", f.Detector)
		}
	}
}

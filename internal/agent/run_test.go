package agent_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/agent"
	"github.com/elastio/database-monitoring-agent/internal/corpus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/retention"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/sizes"
	"github.com/elastio/database-monitoring-agent/internal/window"
)

const (
	corpusDir = "../../testdata/corpus"
	systemID  = "7000000000000000001"
	timeline  = "1"
)

// scriptedSource is a stream the test feeds by hand. It keeps the two rules
// a real source enforces on Acknowledge, refusing a position it never
// emitted and never moving backwards, because the test is about what gets
// acknowledged.
type scriptedSource struct {
	id   string
	in   chan evidence.Envelope
	done chan struct{}
	once sync.Once

	mu        sync.Mutex
	emitted   uint64
	confirmed uint64
	acked     []evidence.Position
	lastData  time.Time
	caughtUp  time.Time
	closed    bool
	// neverHeard makes the server say nothing on this stream, from the
	// start; quietSince, when set, makes it stop saying anything then.
	// Otherwise the server is always just heard from.
	neverHeard bool
	quietSince time.Time
	// serverSent and serverReceived are what ServerClock reports: the
	// primary's clock on the latest frame and when it was taken. Zero says
	// nothing has arrived.
	serverSent, serverReceived time.Time
}

func (s *scriptedSource) ServerClock() (time.Time, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.serverSent, s.serverReceived
}

func newScripted(id string) *scriptedSource {
	return &scriptedSource{id: id, in: make(chan evidence.Envelope), done: make(chan struct{})}
}

func (s *scriptedSource) ID() string { return s.id }

func (s *scriptedSource) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	out := make(chan evidence.Envelope)
	errs := make(chan error, 1)
	go func() {
		defer close(out)
		defer close(errs)
		for {
			select {
			case e := <-s.in:
				s.mu.Lock()
				s.emitted = e.Commit.Ordinal
				s.lastData = time.Now()
				s.mu.Unlock()
				select {
				case out <- e:
				case <-ctx.Done():
					return
				case <-s.done:
					return
				}
			case <-ctx.Done():
				return
			case <-s.done:
				return
			}
		}
	}()
	return out, errs
}

func (s *scriptedSource) Acknowledge(_ context.Context, pos evidence.Position) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if pos.Ordinal > s.emitted {
		return fmt.Errorf("refusing to acknowledge %d past what was emitted (%d)", pos.Ordinal, s.emitted)
	}
	if pos.Ordinal < s.confirmed {
		return fmt.Errorf("refusing to acknowledge %d behind %d", pos.Ordinal, s.confirmed)
	}
	s.confirmed = pos.Ordinal
	s.acked = append(s.acked, pos)
	return nil
}

func (s *scriptedSource) Liveness() (time.Time, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.neverHeard:
		return time.Time{}, s.lastData
	case !s.quietSince.IsZero():
		return s.quietSince, s.lastData
	}
	return time.Now(), s.lastData
}

// fallSilent makes the server stop talking on this stream from now on.
func (s *scriptedSource) fallSilent() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.quietSince = time.Now()
}

func (s *scriptedSource) CaughtUp() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.caughtUp
}

func (s *scriptedSource) Confirmed() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.confirmed
}

func (s *scriptedSource) Settled() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.emitted == s.confirmed
}

func (s *scriptedSource) Close() error {
	s.once.Do(func() { close(s.done) })
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

// highestAcked is the highest position ever acknowledged on this source.
func (s *scriptedSource) highestAcked() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var max uint64
	for _, p := range s.acked {
		if p.Ordinal > max {
			max = p.Ordinal
		}
	}
	return max
}

func (s *scriptedSource) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

type fakeMonitor struct {
	sizes map[string]int
	lost  *atomic.Bool
}

func (m *fakeMonitor) Observe(_ context.Context, slot string) (retention.Observation, error) {
	obs := retention.Observation{Slot: slot, Exists: true, Active: true, Status: "reserved"}
	if m.lost != nil && m.lost.Load() {
		obs.Status, obs.Active = "lost", false
	}
	return obs, nil
}
func (m *fakeMonitor) Sizes(context.Context, string) (sizes.Estimate, error) {
	return sizes.Estimate{Rows: m.sizes}, nil
}
func (m *fakeMonitor) Close(context.Context) error { return nil }

// fakeDialer hands out scripted sources and remembers every one.
type fakeDialer struct {
	sizes map[string]int
	// lost makes every monitor report the slot as lost.
	lost atomic.Bool
	// caughtUp makes every stream report, from the moment it opens, that it
	// has read everything written before it did.
	caughtUp bool
	// silent is how many of the next streams the server never says
	// anything on.
	silent atomic.Int32
	// system is the system identifier the server reports; "" is systemID.
	system string

	mu      sync.Mutex
	sources []*scriptedSource
}

func (d *fakeDialer) Identify(context.Context) (agent.Identity, error) {
	system := d.system
	if system == "" {
		system = systemID
	}
	return agent.Identity{SystemIdentifier: system, Lineage: timeline, ServerVersion: "16.3", Host: "db.example", Port: 5432, Database: "app", User: "quell"}, nil
}

func (d *fakeDialer) Replicate(_ context.Context, sourceID, _ string, _ uint64, _ func() bool) (agent.Replication, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := newScripted(sourceID)
	if d.caughtUp {
		s.caughtUp = time.Now()
	}
	if d.silent.Add(-1) >= 0 {
		s.neverHeard = true
	} else {
		d.silent.Store(0)
	}
	d.sources = append(d.sources, s)
	return s, nil
}

func (d *fakeDialer) Monitor(context.Context) (agent.Monitor, error) {
	return &fakeMonitor{sizes: d.sizes, lost: &d.lost}, nil
}

func (d *fakeDialer) current() *scriptedSource {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.sources) == 0 {
		return nil
	}
	return d.sources[len(d.sources)-1]
}

func (d *fakeDialer) replicated() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.sources)
}

// push feeds one envelope into the current stream.
func (d *fakeDialer) push(t *testing.T, e evidence.Envelope) {
	t.Helper()
	src := waitFor(t, "a stream to be open", func() *scriptedSource { return d.current() }, func(s *scriptedSource) bool { return s != nil })
	select {
	case src.in <- e:
	case <-time.After(5 * time.Second):
		t.Fatal("the stream did not take an envelope")
	}
}

// scenario loads a corpus scenario re-identified as this agent's database,
// so the ledger and the windower file it under the source the agent registers.
func scenario(t *testing.T, id string) ([]evidence.Envelope, map[string]int) {
	t.Helper()
	manifest, err := corpus.LoadManifest(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(filepath.Join(corpusDir, id+".ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	envelopes, err := evidence.ReadNDJSON(f)
	if err != nil {
		t.Fatal(err)
	}
	for i := range envelopes {
		envelopes[i].SourceID = systemID
		envelopes[i].Lineage = systemID + "-" + timeline
	}
	for _, sc := range manifest.Scenarios {
		if sc.ScenarioID == id {
			return evidence.SortedByCommit(envelopes), sc.Tables
		}
	}
	t.Fatalf("scenario %s is not in the manifest", id)
	return nil, nil
}

func waitFor[T any](t *testing.T, what string, get func() T, ok func(T) bool) T {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		v := get()
		if ok(v) {
			return v
		}
		if time.Now().After(deadline) {
			t.Fatalf("waited 10s for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// rig runs one agent against the fake server with intervals short enough to
// test and a policy whose idle period is milliseconds, not a minute.
type rig struct {
	server *fakeServer
	dialer *fakeDialer
	done   chan error
	stop   context.CancelFunc
	halted bool
}

// halt stops the agent and waits for it, so a second one can open the same
// ledger: a task replaced, as Fargate replaces one.
func (r *rig) halt(t *testing.T) {
	t.Helper()
	r.stop()
	select {
	case err := <-r.done:
		if err != nil {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
	r.halted = true
}

func start(t *testing.T, server *fakeServer, dialer *fakeDialer, adjust func(*agent.Config)) *rig {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	policy := window.DefaultPolicy()
	policy.Idle = 150 * time.Millisecond
	cfg := agent.Config{
		ServerURL: server.URL, APIKey: server.token, DatabaseURL: "postgres://quell@db.example/app",
		Slot: "quell", Publication: "quell", LedgerPath: filepath.Join(t.TempDir(), "ledger"),
		AgentVersion: "test", Policy: policy,
		Intervals: agent.Intervals{Tick: 20 * time.Millisecond, Observe: 50 * time.Millisecond, Keepalive: time.Minute, Heartbeat: 40 * time.Millisecond},
		Log:       log.New(io.Discard, "", 0),
		Dialer:    dialer,
	}
	if testing.Verbose() {
		cfg.Log = log.New(os.Stderr, "agent: ", log.Lmicroseconds)
	}
	if adjust != nil {
		adjust(&cfg)
	}
	r := &rig{server: server, dialer: dialer, done: make(chan error, 1), stop: cancel}
	go func() { r.done <- agent.Run(ctx, cfg) }()
	t.Cleanup(func() {
		cancel()
		if r.halted {
			return
		}
		select {
		case err := <-r.done:
			if err != nil {
				t.Errorf("Run returned %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("Run did not return after cancellation")
		}
		server.Close()
	})
	return r
}

// The acknowledgement rule, end to end. Evidence accepted into the ledger is
// never acknowledged while the server has not accepted a window for it; once
// the server accepts the window, the slot advances to its end.
func TestAMassDeleteBecomesAWindowAndTheSlotAdvancesOnlyAfterAcceptance(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-01-mass-delete")
	server := newFakeServer()
	server.set(func(s *fakeServer) { s.holdWindow = true })
	dialer := &fakeDialer{sizes: sizes}
	r := start(t, server, dialer, nil)

	for _, e := range envelopes {
		dialer.push(t, e)
	}
	last := envelopes[len(envelopes)-1].Commit
	waitFor(t, "the ledger to hold the evidence", r.server.lastPosition, func(p evidence.Position) bool { return p.Ordinal == last.Ordinal })
	waitFor(t, "the window to be offered and refused", func() int { return r.server.snapshot().windowTries }, func(n int) bool { return n >= 2 })

	src := dialer.current()
	if got := src.highestAcked(); got != 0 {
		t.Fatalf("acknowledged %d while the server had accepted no window: evidence only this host holds was released", got)
	}

	server.set(func(s *fakeServer) { s.holdWindow = false })
	windows := waitFor(t, "an accepted window", func() []protocol.JudgedWindow { return r.server.snapshot().windows }, func(w []protocol.JudgedWindow) bool { return len(w) == 1 })
	win := windows[0]
	if win.To != last {
		t.Errorf("window ends at %v, want %v", win.To, last)
	}
	if win.Transactions != len(envelopes) {
		t.Errorf("window holds %d transactions, want %d", win.Transactions, len(envelopes))
	}
	found := false
	for _, f := range win.Findings {
		if f.Detector == rules.DetectorBulkDeletion && f.Verdict == rules.VerdictFinding {
			found = true
		}
	}
	if !found {
		t.Errorf("no bulk-deletion finding in the window: %+v", win.Findings)
	}
	if len(win.Commits) != win.Transactions || win.CommitsTruncated {
		t.Errorf("a window with a finding sent %d commits (truncated %t) for %d transactions", len(win.Commits), win.CommitsTruncated, win.Transactions)
	}

	waitFor(t, "the slot to advance to the window's end", src.highestAcked, func(n uint64) bool { return n == last.Ordinal })
	if !src.Settled() {
		t.Error("everything is accepted and acknowledged, and the source still reports evidence in flight")
	}
}

// 401 is terminal for reporting and never for the stream. While the token is
// refused the stream keeps reading into the ledger and the slot does not
// move; once the token works the whole backlog is judged.
func TestARefusedTokenDoesNotStopTheStream(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-01-mass-delete")
	server := newFakeServer()
	dialer := &fakeDialer{sizes: sizes}
	r := start(t, server, dialer, nil)
	waitFor(t, "registration", func() int { return len(r.server.snapshot().agents) }, func(n int) bool { return n == 1 })

	server.set(func(s *fakeServer) { s.refuse = 401 })
	for _, e := range envelopes {
		dialer.push(t, e)
	}
	waitFor(t, "the server to refuse a few requests", func() int { return r.server.snapshot().refused }, func(n int) bool { return n >= 5 })

	src := dialer.current()
	if src.isClosed() {
		t.Fatal("a refused token closed the stream")
	}
	if dialer.replicated() != 1 {
		t.Fatalf("the stream reconnected %d times over a refused token", dialer.replicated()-1)
	}
	if got := src.highestAcked(); got != 0 {
		t.Fatalf("acknowledged %d with no window accepted", got)
	}

	server.set(func(s *fakeServer) { s.refuse = 0 })
	windows := waitFor(t, "the backlog to be judged", func() []protocol.JudgedWindow { return r.server.snapshot().windows }, func(w []protocol.JudgedWindow) bool { return len(w) == 1 })
	if windows[0].Transactions != len(envelopes) {
		t.Errorf("window holds %d transactions, want %d: evidence read while the token was refused is missing", windows[0].Transactions, len(envelopes))
	}
	waitFor(t, "the slot to advance", src.highestAcked, func(n uint64) bool { return n == envelopes[len(envelopes)-1].Commit.Ordinal })
}

// A disabled agent closes its stream and keeps heartbeating; turning it back
// on opens a new one, with no restart.
func TestDisabledStopsTheStreamAndReEnablingResumes(t *testing.T) {
	_, sizes := scenario(t, "mal-01-mass-delete")
	server := newFakeServer()
	dialer := &fakeDialer{sizes: sizes}
	r := start(t, server, dialer, nil)
	first := waitFor(t, "a stream", dialer.current, func(s *scriptedSource) bool { return s != nil })

	server.set(func(s *fakeServer) { s.disabled = true })
	waitFor(t, "the stream to close", first.isClosed, func(closed bool) bool { return closed })

	beats := len(r.server.snapshot().heartbeats)
	waitFor(t, "heartbeats to continue", func() int { return len(r.server.snapshot().heartbeats) }, func(n int) bool { return n > beats+2 })
	if dialer.replicated() != 1 {
		t.Fatalf("a disabled agent opened %d more streams", dialer.replicated()-1)
	}
	if hb := r.server.snapshot().heartbeats; hb[len(hb)-1].Stream == nil || hb[len(hb)-1].Stream.Connected {
		t.Error("the heartbeat claims a stream while disabled")
	}

	server.set(func(s *fakeServer) { s.disabled = false })
	waitFor(t, "a new stream", dialer.replicated, func(n int) bool { return n == 2 })
	if dialer.current().isClosed() {
		t.Error("the new stream is already closed")
	}
}

// The slot observer runs beside the stream: retention is reported, and a
// slot the server calls lost opens a coverage gap whose boundary is the
// ledger's last accepted position.
func TestALostSlotOpensAGapAtTheLedgersBoundary(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-01-mass-delete")
	server := newFakeServer()
	dialer := &fakeDialer{sizes: sizes}
	r := start(t, server, dialer, nil)
	for _, e := range envelopes {
		dialer.push(t, e)
	}
	last := envelopes[len(envelopes)-1].Commit
	waitFor(t, "the ledger to hold the evidence", r.server.lastPosition, func(p evidence.Position) bool { return p.Ordinal == last.Ordinal })
	waitFor(t, "a retention observation", func() int { return len(r.server.snapshot().retention) }, func(n int) bool { return n >= 1 })
	if gaps := r.server.snapshot().gaps; len(gaps) != 0 {
		t.Fatalf("a healthy slot opened a gap: %+v", gaps)
	}

	dialer.lost.Store(true)
	gaps := waitFor(t, "a coverage gap", func() []protocol.Gap { return r.server.snapshot().gaps }, func(g []protocol.Gap) bool { return len(g) == 1 })
	if gaps[0].State != "open" || gaps[0].Finding == nil {
		t.Fatalf("gap = %+v", gaps[0])
	}
	if gaps[0].Finding.Coverage == nil || gaps[0].Finding.Coverage.LastAccepted != last.Raw {
		t.Errorf("gap boundary = %+v, want the ledger's %s", gaps[0].Finding.Coverage, last.Raw)
	}
}

// A server speaking another protocol ends the run with a clear error rather
// than being reported to.
func TestAnotherProtocolIsFatal(t *testing.T) {
	server := newFakeServer()
	server.set(func(s *fakeServer) { s.protocol = "2" })
	defer server.Close()
	err := agent.Run(context.Background(), agent.Config{
		ServerURL: server.URL, APIKey: server.token, DatabaseURL: "postgres://quell@db.example/app",
		Slot: "quell", Publication: "quell", LedgerPath: filepath.Join(t.TempDir(), "ledger"),
		Log: log.New(io.Discard, "", 0), Dialer: &fakeDialer{},
	})
	var pe *agent.ProtocolError
	if !errors.As(err, &pe) {
		t.Fatalf("Run returned %v, want a ProtocolError", err)
	}
}

// The heartbeat says how far behind the primary the stream reads, from the
// primary's clock on the latest frame, and says nothing until a frame with a
// clock has arrived.
func TestTheHeartbeatCarriesTheStreamLag(t *testing.T) {
	_, sizes := scenario(t, "mal-01-mass-delete")
	server := newFakeServer()
	dialer := &fakeDialer{sizes: sizes}
	r := start(t, server, dialer, nil)
	src := waitFor(t, "a stream", dialer.current, func(s *scriptedSource) bool { return s != nil })

	latest := func() *protocol.Stream {
		hb := r.server.snapshot().heartbeats
		if len(hb) == 0 {
			return nil
		}
		return hb[len(hb)-1].Stream
	}
	waitFor(t, "a heartbeat with a connected stream", latest, func(s *protocol.Stream) bool { return s != nil && s.Connected })
	if s := latest(); s.LagSeconds != nil {
		t.Errorf("lag %v reported before any frame carried the primary's clock", *s.LagSeconds)
	}

	received := time.Now()
	src.mu.Lock()
	src.serverSent, src.serverReceived = received.Add(-2500*time.Millisecond), received
	src.mu.Unlock()
	s := waitFor(t, "a heartbeat with lag", latest, func(s *protocol.Stream) bool { return s != nil && s.LagSeconds != nil })
	if *s.LagSeconds != 2.5 {
		t.Errorf("lag_seconds = %v, want 2.5", *s.LagSeconds)
	}
}

// Lag is the primary's send time to the agent's receipt. A negative
// difference is clock skew, not a stream ahead of its primary, and reads as
// zero; an unknown either side is no lag at all.
func TestLagSeconds(t *testing.T) {
	at := time.Date(2026, 10, 7, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name           string
		sent, received time.Time
		want           *float64
	}{
		{"behind", at, at.Add(1500 * time.Millisecond), ptr(1.5)},
		{"skewed", at.Add(time.Second), at, ptr(0)},
		{"nothing sent", time.Time{}, at, nil},
		{"nothing received", at, time.Time{}, nil},
	} {
		got := agent.LagSeconds(tc.sent, tc.received)
		switch {
		case tc.want == nil && got != nil:
			t.Errorf("%s: lag %v, want none", tc.name, *got)
		case tc.want != nil && (got == nil || *got != *tc.want):
			t.Errorf("%s: lag %v, want %v", tc.name, got, *tc.want)
		}
	}
}

func ptr(f float64) *float64 { return &f }

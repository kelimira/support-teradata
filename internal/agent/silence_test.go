package agent_test

import (
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/agent"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
)

// shortKeepalive degrades a silent stream after 100 ms and reconnects it
// after 200 ms; heartbeats go every 40 ms, so each state is reported.
func shortKeepalive(c *agent.Config) { c.Intervals.Keepalive = 100 * time.Millisecond }

func (d *fakeDialer) nth(i int) *scriptedSource {
	d.mu.Lock()
	defer d.mu.Unlock()
	if i >= len(d.sources) {
		return nil
	}
	return d.sources[i]
}

// degradedWith waits for a heartbeat reporting degraded with detail holding
// fragment.
func degradedWith(t *testing.T, r *rig, fragment string) protocol.Heartbeat {
	t.Helper()
	var found protocol.Heartbeat
	waitFor(t, "a degraded heartbeat saying "+fragment, func() []protocol.Heartbeat { return r.server.snapshot().heartbeats },
		func(hbs []protocol.Heartbeat) bool {
			for _, hb := range hbs {
				if hb.Status == protocol.StatusDegraded && strings.Contains(hb.Detail, fragment) {
					found = hb
					return true
				}
			}
			return false
		})
	return found
}

// POSITIVE, #21 as it happened on 2026-10-01: the stream opens and the server
// never says anything on it. Before, the heartbeat said streaming for as long
// as that lasted and nothing reconnected; now it says degraded, the stream is
// closed, and a fresh one is opened.
func TestAStreamThatNeverHearsTheServerIsDegradedThenReconnected(t *testing.T) {
	_, sizes := scenario(t, "mal-01-mass-delete")
	dialer := &fakeDialer{sizes: sizes}
	dialer.silent.Store(1)
	r := start(t, newFakeServer(), dialer, shortKeepalive)

	hb := degradedWith(t, r, "since the stream opened")
	if hb.Stream == nil || !hb.Stream.Connected || hb.Stream.LastHeardAt != nil {
		t.Errorf("the degraded heartbeat's stream is %+v; want connected, never heard", hb.Stream)
	}
	waitFor(t, "a second stream", dialer.replicated, func(n int) bool { return n >= 2 })
	if !dialer.nth(0).isClosed() {
		t.Error("the silent stream was not closed before the next was opened; PostgreSQL allows one consumer per slot")
	}
	waitFor(t, "the new stream to report streaming", func() string {
		hbs := r.server.snapshot().heartbeats
		return hbs[len(hbs)-1].Status
	}, func(s string) bool { return s == protocol.StatusStreaming })

	// The new stream is heard from, so it is kept: no reconnect loop.
	time.Sleep(600 * time.Millisecond) // three reconnect periods
	if n := dialer.replicated(); n != 2 {
		t.Errorf("%d streams opened; a stream the server talks on was reconnected anyway", n)
	}
}

// POSITIVE, and the evidence rule across the reconnect. The server is heard,
// then stops talking with half the scenario read. The agent reconnects, the
// new stream redelivers the last transaction (as a server resuming from the
// confirmed position does) and carries the rest. Every transaction is judged
// exactly once, and nothing is acknowledged on the silent stream that the
// server had not accepted a window for.
func TestAStreamThatFallsSilentIsReconnectedWithoutLosingOrDuplicatingEvidence(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-02-escalating-blast-radius")
	server := newFakeServer()
	server.set(func(s *fakeServer) { s.holdWindow = true })
	dialer := &fakeDialer{sizes: sizes}
	r := start(t, server, dialer, shortKeepalive)

	half := len(envelopes) / 2
	for _, e := range envelopes[:half] {
		dialer.push(t, e)
	}
	waitFor(t, "the ledger to hold the first half", server.lastPosition,
		func(p evidence.Position) bool { return p.Ordinal == envelopes[half-1].Commit.Ordinal })
	first := dialer.current()
	first.fallSilent()

	degradedWith(t, r, "nothing heard from the server for")
	waitFor(t, "a second stream", dialer.replicated, func(n int) bool { return n == 2 })
	if !first.isClosed() {
		t.Error("the silent stream was not closed")
	}
	if got := first.highestAcked(); got != 0 {
		t.Errorf("the silent stream acknowledged %d with no window accepted", got)
	}

	server.set(func(s *fakeServer) { s.holdWindow = false })
	for _, e := range envelopes[half-1:] {
		dialer.push(t, e)
	}
	last := envelopes[len(envelopes)-1].Commit
	windows := waitFor(t, "every transaction to be judged", func() []protocol.JudgedWindow { return server.snapshot().windows },
		func(w []protocol.JudgedWindow) bool { return len(w) > 0 && w[len(w)-1].To.Ordinal == last.Ordinal })
	total := 0
	for _, w := range windows {
		total += w.Transactions
	}
	if total != len(envelopes) {
		t.Errorf("windows hold %d transactions, want %d: the reconnect lost or duplicated evidence", total, len(envelopes))
	}
	waitFor(t, "the slot to advance on the new stream", dialer.current().highestAcked, func(n uint64) bool { return n == last.Ordinal })
}

// NEGATIVE. A stream the server keeps talking on is never degraded and never
// reconnected, however long it carries no transaction: a quiet database is
// not a silent stream.
func TestAStreamTheServerTalksOnIsNeitherDegradedNorReconnected(t *testing.T) {
	_, sizes := scenario(t, "mal-01-mass-delete")
	dialer := &fakeDialer{sizes: sizes}
	r := start(t, newFakeServer(), dialer, shortKeepalive)

	waitFor(t, "a stream", dialer.current, func(s *scriptedSource) bool { return s != nil })
	time.Sleep(800 * time.Millisecond) // four reconnect periods, no transaction
	if n := dialer.replicated(); n != 1 {
		t.Errorf("%d streams opened over a quiet database", n)
	}
	hbs := r.server.snapshot().heartbeats
	if len(hbs) < 5 {
		t.Fatalf("only %d heartbeats in 800ms", len(hbs))
	}
	for _, hb := range hbs {
		if hb.Status == protocol.StatusDegraded {
			t.Fatalf("a stream the server talks on was reported degraded: %q", hb.Detail)
		}
	}
}

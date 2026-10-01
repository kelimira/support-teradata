package agent_test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/agent"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
)

// restartWithAnOpenWindow runs the orders-uat failure of 2026-10-01: an agent
// holds evidence in its ledger that no accepted window covers, it is replaced,
// and its successor opens the same ledger against a database where nothing
// more is ever written. It returns the successor and the last commit.
func restartWithAnOpenWindow(t *testing.T, caughtUp bool) (*rig, evidence.Position) {
	t.Helper()
	envelopes, sizes := scenario(t, "mal-01-mass-delete")
	ledger := filepath.Join(t.TempDir(), "ledger")
	onLedger := func(c *agent.Config) { c.LedgerPath = ledger }

	server := newFakeServer()
	server.set(func(s *fakeServer) { s.holdWindow = true })
	first := start(t, server, &fakeDialer{sizes: sizes}, onLedger)
	for _, e := range envelopes {
		first.dialer.push(t, e)
	}
	last := envelopes[len(envelopes)-1].Commit
	waitFor(t, "the ledger to hold the evidence", server.lastPosition, func(p evidence.Position) bool { return p.Ordinal == last.Ordinal })
	waitFor(t, "the window to be offered and refused", func() int { return server.snapshot().windowTries }, func(n int) bool { return n >= 1 })
	first.halt(t)

	server.set(func(s *fakeServer) { s.holdWindow = false })
	return start(t, server, &fakeDialer{sizes: sizes, caughtUp: caughtUp}, onLedger), last
}

func closedThrough(r *rig, last evidence.Position) bool {
	for _, w := range r.server.snapshot().windows {
		if w.To.Ordinal == last.Ordinal {
			return true
		}
	}
	return false
}

// POSITIVE. Once the new stream has read everything written before it opened,
// silence is quiet, and the carried window closes on the idle period. Before
// the fix it never closed, so it was never accepted, the slot never advanced,
// and PostgreSQL invalidated the slot at max_slot_wal_keep_size.
func TestARestartedAgentClosesTheWindowItCarriedOnceTheStreamHasCaughtUp(t *testing.T) {
	r, last := restartWithAnOpenWindow(t, true)
	windows := waitFor(t, "the carried window to close with no new transaction", func() []protocol.JudgedWindow { return r.server.snapshot().windows },
		func([]protocol.JudgedWindow) bool { return closedThrough(r, last) })
	got := windows[len(windows)-1]
	if got.To.Ordinal != last.Ordinal {
		t.Fatalf("the last accepted window ends at %v, want %v", got.To, last)
	}
	if got.ClosedBy != "idle 150ms" {
		t.Errorf("the carried window closed by %q, want the idle period", got.ClosedBy)
	}
}

// NEGATIVE. Until the stream has caught up, silence may be a backlog holding a
// transaction that belongs in the open window, so it must stay open.
func TestARestartedAgentHoldsTheWindowOpenWhileTheStreamMayBeBehind(t *testing.T) {
	r, last := restartWithAnOpenWindow(t, false)
	waitFor(t, "the successor to heartbeat", func() int { return len(r.server.snapshot().heartbeats) }, func(n int) bool { return n >= 3 })
	time.Sleep(600 * time.Millisecond) // four idle periods
	if closedThrough(r, last) {
		t.Fatal("the carried window closed before the stream had read what was written before it opened; " +
			"a transaction still in the backlog would be judged in a window of its own")
	}
}

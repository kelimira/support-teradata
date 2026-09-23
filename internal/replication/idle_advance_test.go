package replication

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
)

func drain(t *testing.T, c *Conn) {
	t.Helper()
	for {
		if _, err := c.Next(context.Background()); err != nil {
			return
		}
	}
}

// The measured failure: a healthy stream on a quiet database never confirms
// anything, and the server retains write-ahead log until the slot is lost.
func TestAnIdleSlotAdvancesToTheServersPosition(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{
		keepalive(5000, false), keepalive(7000, true), keepalive(7000, false),
	}}
	c := s.conn()
	c.SetSettled(func() bool { return true })
	drain(t, c)

	want := []uint64{5000, 7000}
	if len(s.sent) != len(want) || s.sent[0] != want[0] || s.sent[1] != want[1] {
		t.Fatalf("status updates = %v, want %v: an idle slot must follow the server, "+
			"once per new position and not again for one already confirmed", s.sent, want)
	}
}

// The rule upstream wrote must hold whenever anything is in flight. Advancing
// here releases write-ahead log for a transaction that is stored nowhere.
func TestNothingAdvancesWhileEvidenceIsInFlight(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{keepalive(5000, true), keepalive(9000, false)}}
	c := s.conn()
	c.SetSettled(func() bool { return false })
	drain(t, c)

	if len(s.sent) != 1 || s.sent[0] != 0 {
		t.Fatalf("status updates = %v, want [0]: with evidence in flight the only reply is the one "+
			"the server asked for, and it reports what was confirmed, which is nothing", s.sent)
	}
}

// Opt-in: with no settled function this is upstream's connection exactly.
func TestWithoutSetSettledTheConnectionIsUnchanged(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{keepalive(5000, true), keepalive(9000, false)}}
	drain(t, s.conn())

	if len(s.sent) != 1 || s.sent[0] != 0 {
		t.Fatalf("status updates = %v, want [0]", s.sent)
	}
}

// An idle advance must never be undone by a later, smaller confirmation.
func TestALaterSmallerConfirmationDoesNotRewindAnIdleAdvance(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{keepalive(5000, false), xlogData(5100, "x")}}
	c := s.conn()
	c.SetSettled(func() bool { return true })
	if _, err := c.Next(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.Confirm(context.Background(), 4000); err != nil {
		t.Fatal(err)
	}
	if last := s.sent[len(s.sent)-1]; last != 5000 {
		t.Fatalf("after confirming 4000 the server was told %d; it must still be told 5000", last)
	}
}

func TestAFailedIdleAdvanceIsTerminal(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{keepalive(5000, false)}, fail: errors.New("broken pipe")}
	c := s.conn()
	c.SetSettled(func() bool { return true })
	if _, err := c.Next(context.Background()); err == nil {
		t.Fatal("a status update that could not be sent was swallowed")
	}
}

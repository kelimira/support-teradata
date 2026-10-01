package replication

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// The periodic update asks the server to answer. A walsender pings only a
// client that has gone quiet and this one never does, so without the request
// a caught-up stream on a quiet database heard nothing for minutes and read as
// dead (orders-uat, 2026-10-01).
func TestThePeriodicStatusAsksTheServerToAnswer(t *testing.T) {
	r := newRecorder()
	c := r.conn()
	defer c.Close()
	c.keepStatus(20 * time.Millisecond)

	waitFor(t, "two periodic status updates", func() bool { return len(r.replies()) >= 2 })
	for i, asked := range r.replies() {
		if !asked {
			t.Fatalf("periodic update %d did not request a reply; a quiet server would then say nothing", i)
		}
	}
}

// Only the periodic update asks. A confirmation that asked would be answered
// by a keepalive, which advances an idle slot, which confirms again: a loop.
func TestAConfirmationDoesNotAskForAnAnswer(t *testing.T) {
	r := newRecorder()
	c := r.conn()
	defer c.Close()
	if err := c.Confirm(context.Background(), 500); err != nil {
		t.Fatal(err)
	}
	if got := r.replies(); len(got) != 1 || got[0] {
		t.Fatalf("replies requested = %v, want [false]", got)
	}
}

// CaughtUp is set by the first keepalive at or past where the server's log
// ended when the stream opened, and not before: below it, silence may still
// be a backlog.
func TestCaughtUpWaitsForTheServersPositionAtOpen(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{
		keepalive(3000, false), xlogData(4000, "a transaction"),
	}}
	c := s.conn()
	c.target = 5000
	drain(t, c)
	if got := c.CaughtUp(); !got.IsZero() {
		t.Fatalf("CaughtUp = %v after the stream reported only 3000 and data at 4000, short of 5000", got)
	}

	s.inbound, s.at = []pgproto3.BackendMessage{keepalive(5000, false), keepalive(9000, false)}, 0
	at := time.Unix(1_700_000_100, 0)
	c.now = func() time.Time { return at }
	drain(t, c)
	if got := c.CaughtUp(); !got.Equal(at) {
		t.Fatalf("CaughtUp = %v, want %v: the keepalive at 5000 reached the position at open", got, at)
	}

	// Set once. A later keepalive is not a later catch-up.
	s.inbound, s.at = []pgproto3.BackendMessage{keepalive(12000, false)}, 0
	c.now = func() time.Time { return at.Add(time.Hour) }
	drain(t, c)
	if got := c.CaughtUp(); !got.Equal(at) {
		t.Fatalf("CaughtUp moved to %v; it records the first time the stream caught up", got)
	}
}

// With no position from the server there is nothing to have caught up to, and
// the connection claims nothing: the behaviour from before CaughtUp existed.
func TestCaughtUpStaysZeroWhenTheServerWouldNotSayWhereItWas(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{keepalive(1<<40, false)}}
	c := s.conn()
	drain(t, c)
	if got := c.CaughtUp(); !got.IsZero() {
		t.Fatalf("CaughtUp = %v with no target", got)
	}
}

func TestParseLSNReadsWhatPostgreSQLPrints(t *testing.T) {
	for in, want := range map[string]uint64{"32/5C000060": 0x32_5C000060, "0/0": 0, " 1/A ": 1<<32 | 0xA} {
		if got, err := parseLSN(in); err != nil || got != want {
			t.Errorf("parseLSN(%q) = %X, %v; want %X", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "5C000060", "G/1", "1/100000000"} {
		if _, err := parseLSN(bad); err == nil {
			t.Errorf("parseLSN(%q) succeeded", bad)
		}
	}
}

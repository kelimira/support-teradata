package replication

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// A quiet database and a dead stream are indistinguishable from every layer
// above this one: both produce no envelopes. These tests pin the only thing that
// separates them.

func TestKeepalivesProveTheStreamIsAliveWithoutData(t *testing.T) {
	clock := time.Date(2026, 8, 21, 3, 0, 0, 0, time.UTC)
	tick := func() { clock = clock.Add(time.Minute) }

	s := &scripted{inbound: []pgproto3.BackendMessage{
		xlogData(1, "a transaction"),
		keepalive(2000, false),
		keepalive(3000, false),
		keepalive(4000, true),
		xlogData(5, "another transaction"),
	}}
	c := s.conn()
	c.now = func() time.Time { tick(); return clock }
	ctx := context.Background()

	// First: data arrives. Both marks move together.
	if _, err := c.Next(ctx); err != nil {
		t.Fatalf("Next: %v", err)
	}
	heard1, data1 := c.Liveness()
	if !heard1.Equal(data1) {
		t.Errorf("after a transaction, lastHeard %v and lastData %v should coincide", heard1, data1)
	}

	// Then: three keepalives and a transaction. The keepalives are consumed
	// inside Next, so this single call covers the quiet period.
	if _, err := c.Next(ctx); err != nil {
		t.Fatalf("Next: %v", err)
	}
	heard2, data2 := c.Liveness()

	if !heard2.After(heard1) {
		t.Error("keepalives did not advance lastHeard; a quiet but healthy stream would " +
			"look dead, and the only signal distinguishing it was discarded")
	}
	if !data2.After(data1) {
		t.Error("the second transaction did not advance lastData")
	}
}

// The case that matters: keepalives arriving with no data at all. lastHeard must
// move and lastData must not, because that gap IS the distinction.
func TestAQuietDatabaseIsNotADeadStream(t *testing.T) {
	clock := time.Date(2026, 8, 21, 3, 0, 0, 0, time.UTC)

	s := &scripted{inbound: []pgproto3.BackendMessage{
		keepalive(1000, false),
		keepalive(2000, false),
		keepalive(3000, false),
		xlogData(4, "finally"),
	}}
	c := s.conn()
	c.now = func() time.Time { clock = clock.Add(time.Minute); return clock }

	// Observe mid-stream by stopping after the keepalives: a receive that
	// reports the context is done leaves the marks as the keepalives set them.
	ctx, cancel := context.WithCancel(context.Background())
	s.inbound = s.inbound[:3]
	go func() { time.Sleep(20 * time.Millisecond); cancel() }()
	_, _ = c.Next(ctx)

	heard, data := c.Liveness()
	if heard.IsZero() {
		t.Fatal("three keepalives arrived and lastHeard is zero; the stream would be " +
			"reported dead while the server is plainly talking to us")
	}
	if !data.IsZero() {
		t.Errorf("lastData = %v after keepalives only; a keepalive is not a transaction "+
			"and treating it as one makes a dead-but-connected stream look productive", data)
	}
}

// Before anything arrives both are zero. Reporting the connect time would let a
// stream that never delivered a frame look freshly healthy.
func TestLivenessIsZeroBeforeAnythingArrives(t *testing.T) {
	c := (&scripted{}).conn()
	heard, data := c.Liveness()
	if !heard.IsZero() || !data.IsZero() {
		t.Errorf("a connection that has heard nothing reports heard=%v data=%v; both must "+
			"be zero", heard, data)
	}
}

// Notices and parameter status messages are protocol chatter, not evidence that
// the replication stream is delivering. They are also not nothing: they prove
// the socket is alive. Pinned so the choice is deliberate rather than accidental.
func TestOnlyReplicationFramesCountAsBeingHeard(t *testing.T) {
	clock := time.Date(2026, 8, 21, 3, 0, 0, 0, time.UTC)
	s := &scripted{inbound: []pgproto3.BackendMessage{
		&pgproto3.NoticeResponse{Message: "chatter"},
		&pgproto3.ParameterStatus{Name: "TimeZone", Value: "UTC"},
		xlogData(1, "data"),
	}}
	c := s.conn()
	c.now = func() time.Time { clock = clock.Add(time.Minute); return clock }

	if _, err := c.Next(context.Background()); err != nil {
		t.Fatalf("Next: %v", err)
	}
	heard, data := c.Liveness()
	// Only the XLogData advanced either mark: one tick, both equal.
	if !heard.Equal(data) {
		t.Errorf("heard=%v data=%v; a notice must not count as hearing from the "+
			"replication stream", heard, data)
	}
}

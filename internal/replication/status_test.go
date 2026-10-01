package replication

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// recorder is a server that says nothing unless told to and records every
// standby status update, safely: keepStatus sends from its own goroutine.
type recorder struct {
	mu      sync.Mutex
	sent    []uint64
	asked   []bool // whether each update requested a reply
	fail    error
	inbound chan pgproto3.BackendMessage
	broken  chan error // a receive in progress fails with what arrives here
}

func newRecorder() *recorder {
	return &recorder{inbound: make(chan pgproto3.BackendMessage, 8), broken: make(chan error, 1)}
}

func (r *recorder) recv(ctx context.Context) (pgproto3.BackendMessage, error) {
	select {
	case m := <-r.inbound:
		return m, nil
	case err := <-r.broken:
		return nil, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *recorder) send(buf []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fail != nil {
		return r.fail
	}
	body := buf[5:]
	if body[0] != standbyStatusID {
		return errors.New("not a standby status update")
	}
	r.sent = append(r.sent, binary.BigEndian.Uint64(body[1:9]))
	r.asked = append(r.asked, body[len(body)-1] == 1)
	return nil
}

func (r *recorder) replies() []bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]bool(nil), r.asked...)
}

func (r *recorder) updates() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint64(nil), r.sent...)
}

func (r *recorder) conn() *Conn {
	return newConn(r.recv, r.send, func(string) error { return nil }, func(context.Context) error { return nil })
}

// waitFor polls until cond holds or a generous deadline passes. The deadline
// is a ceiling for a loaded machine, not the expected time.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The fault in #9: a consumer that is not reading must still tell the server
// it is alive. Nobody calls Next or Confirm here, which is the connection's
// view of an agent busy with a backlog.
func TestStatusIsSentWhileNobodyReads(t *testing.T) {
	r := newRecorder()
	c := r.conn()
	defer c.Close()
	c.keepStatus(20 * time.Millisecond)

	waitFor(t, "three periodic status updates", func() bool { return len(r.updates()) >= 3 })
	for i, lsn := range r.updates() {
		if lsn != 0 {
			t.Fatalf("update %d reported %d with nothing confirmed; saying the stream is alive "+
				"must not release anything", i, lsn)
		}
	}
}

// Saying the stream is alive reports what was confirmed, and never the
// server's walEnd: confirming walEnd frees WAL the ledger may not hold, which
// is invariant 4 broken on a timer.
func TestPeriodicStatusReportsOnlyTheConfirmedPosition(t *testing.T) {
	r := newRecorder()
	c := r.conn()
	defer c.Close()

	// A keepalive announcing a server position far ahead, consumed by Next
	// without a reply request, so nothing confirms it.
	r.inbound <- keepalive(9_999, false)
	r.inbound <- xlogData(100, "B")
	if _, err := c.Next(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.Confirm(context.Background(), 500); err != nil {
		t.Fatal(err)
	}

	c.keepStatus(20 * time.Millisecond)
	before := len(r.updates())
	waitFor(t, "periodic updates after a confirmation", func() bool { return len(r.updates()) >= before+3 })
	for i, lsn := range r.updates() {
		if lsn != 500 {
			t.Fatalf("update %d reported %d; want 500, the confirmed position. 9999 is the "+
				"server's walEnd and must never be reported", i, lsn)
		}
	}
}

func TestPeriodicStatusStopsAtClose(t *testing.T) {
	r := newRecorder()
	c := r.conn()
	c.keepStatus(20 * time.Millisecond)
	waitFor(t, "a periodic update", func() bool { return len(r.updates()) >= 1 })

	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// Close waits for the goroutine, so nothing can be sent after it returns.
	n := len(r.updates())
	time.Sleep(100 * time.Millisecond)
	if got := len(r.updates()); got != n {
		t.Fatalf("%d status updates were sent after Close returned", got-n)
	}
}

// A stream that can no longer say it is alive is about to be cut. The caller
// is waiting in Next, so that is where it learns.
func TestAFailedPeriodicUpdateEndsTheStream(t *testing.T) {
	r := newRecorder()
	r.fail = errors.New("broken pipe")
	c := r.conn()
	defer c.Close()
	c.keepStatus(20 * time.Millisecond)

	waitFor(t, "the periodic update to fail", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.statusErr != nil
	})
	_, err := c.Next(context.Background())
	if err == nil || !strings.Contains(err.Error(), "keeping the stream alive") ||
		!strings.Contains(err.Error(), "broken pipe") {
		t.Fatalf("Next returned %v; want the failed status update", err)
	}
}

func TestStatusIntervalFitsInsideTheServerTimeout(t *testing.T) {
	for _, tc := range []struct {
		timeout, want time.Duration
	}{
		{60 * time.Second, DefaultStatusInterval}, // PostgreSQL's default
		{0, DefaultStatusInterval},                // timeout disabled
		{2 * time.Second, 2 * time.Second / 3},
		{30 * time.Second, DefaultStatusInterval}, // a third is exactly the default
		{29 * time.Second, 29 * time.Second / 3},
	} {
		if got := statusInterval(tc.timeout); got != tc.want {
			t.Errorf("statusInterval(%v) = %v, want %v", tc.timeout, got, tc.want)
		}
	}
}

func TestParseGUCDuration(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"1min": time.Minute, "60s": time.Minute, "2s": 2 * time.Second,
		"500ms": 500 * time.Millisecond, "0": 0, "1500": 1500 * time.Millisecond,
		"1h": time.Hour, " 30s ": 30 * time.Second,
	} {
		got, err := parseGUCDuration(in)
		if err != nil || got != want {
			t.Errorf("parseGUCDuration(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"", "s", "10 fortnights", "-5s", "1.5s"} {
		if got, err := parseGUCDuration(in); err == nil {
			t.Errorf("parseGUCDuration(%q) = %v; want an error", in, got)
		}
	}
}

// Every status write is bounded, and the bound is lifted after it: a write
// stalled on a dead connection must not hold the lock Close needs, and a
// deadline left behind would fail the next write it was never meant for.
func TestAStatusWriteIsBoundedAndTheBoundLifted(t *testing.T) {
	r := newRecorder()
	c := r.conn()
	defer c.Close()
	var deadlines []time.Time
	c.writeDeadline = func(d time.Time) error {
		deadlines = append(deadlines, d) // under c.mu, as every status write is
		return nil
	}
	before := time.Now()
	if err := c.Confirm(context.Background(), 7); err != nil {
		t.Fatal(err)
	}
	if len(deadlines) != 2 {
		t.Fatalf("%d deadline calls for one write, want set then clear", len(deadlines))
	}
	if set := deadlines[0]; set.Before(before.Add(statusWriteTimeout)) || set.After(time.Now().Add(statusWriteTimeout)) {
		t.Errorf("deadline set to %v, want about %v from now", set, statusWriteTimeout)
	}
	if !deadlines[1].IsZero() {
		t.Errorf("deadline left at %v after the write", deadlines[1])
	}
}

// A write that hits its deadline fails like any other, and the periodic
// update's failure reaches Next with its cause intact for errors.Is.
func TestATimedOutStatusWriteReachesNextAsItsCause(t *testing.T) {
	r := newRecorder()
	r.fail = os.ErrDeadlineExceeded
	c := r.conn()
	defer c.Close()
	c.keepStatus(20 * time.Millisecond)
	waitFor(t, "the periodic update to fail", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.statusErr != nil
	})
	if _, err := c.Next(context.Background()); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Next returned %v; want it to wrap os.ErrDeadlineExceeded", err)
	}
}

// The other way the failure reaches the caller: Next is already waiting in a
// receive when the periodic update fails, and the receive then fails too, as
// it does on a dead socket. Both causes stay reachable with errors.Is.
func TestAStatusFailureDuringAReceiveKeepsBothCauses(t *testing.T) {
	r := newRecorder()
	r.fail = os.ErrDeadlineExceeded
	c := r.conn()
	defer c.Close()

	got := make(chan error, 1)
	go func() {
		_, err := c.Next(context.Background())
		got <- err
	}()
	time.Sleep(20 * time.Millisecond) // Next is parked in the receive
	c.keepStatus(10 * time.Millisecond)
	waitFor(t, "the periodic update to fail", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.statusErr != nil
	})
	r.broken <- io.ErrUnexpectedEOF

	err := <-got
	if !errors.Is(err, io.ErrUnexpectedEOF) || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Next returned %v; want both the receive's and the status update's cause", err)
	}
}

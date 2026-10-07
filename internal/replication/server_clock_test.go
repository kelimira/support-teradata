package replication

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// pgMicros is t as a replication protocol timestamp: microseconds since
// 2000-01-01 UTC.
func pgMicros(t time.Time) int64 {
	return t.Sub(time.Unix(pgEpoch, 0)).Microseconds()
}

func clockedKeepalive(walEnd uint64, sent time.Time) *pgproto3.CopyData {
	b := keepalive(walEnd, false).Data
	binary.BigEndian.PutUint64(b[9:17], uint64(pgMicros(sent)))
	return copyData(b)
}

func clockedXLogData(walStart uint64, payload string, sent time.Time) *pgproto3.CopyData {
	b := xlogData(walStart, payload).Data
	binary.BigEndian.PutUint64(b[17:25], uint64(pgMicros(sent)))
	return copyData(b)
}

// Both frame kinds carry the primary's clock, and it is read from the offset
// the protocol puts it at, in the protocol's own epoch.
func TestParseFrameKeepsTheServerClock(t *testing.T) {
	sent := time.Date(2026, 10, 7, 12, 0, 0, 123456000, time.UTC)

	k, err := parseFrame(clockedKeepalive(0x2000, sent).Data)
	if err != nil {
		t.Fatal(err)
	}
	if got := serverTime(k.serverClock); !got.Equal(sent) {
		t.Errorf("keepalive server clock = %v, want %v", got, sent)
	}
	if k.walEnd != 0x2000 {
		t.Errorf("keeping the clock moved walEnd: %#x", k.walEnd)
	}

	x, err := parseFrame(clockedXLogData(0x10, "payload", sent).Data)
	if err != nil {
		t.Fatal(err)
	}
	if got := serverTime(x.serverClock); !got.Equal(sent) {
		t.Errorf("XLogData server clock = %v, want %v", got, sent)
	}
	if string(x.payload) != "payload" {
		t.Errorf("keeping the clock moved the payload: %q", x.payload)
	}
}

// An unset clock is not 2000-01-01: it says nothing.
func TestAnUnsetServerClockIsUnknown(t *testing.T) {
	if got := serverTime(0); !got.IsZero() {
		t.Errorf("serverTime(0) = %v, want zero", got)
	}
}

// ServerClock pairs the primary's clock on the LATEST frame with when this
// client took that frame, so a frame left waiting while the consumer was busy
// shows as lag. A frame without a clock does not erase the last one known.
func TestServerClockFollowsTheLatestFrame(t *testing.T) {
	primary := time.Date(2026, 10, 7, 12, 0, 0, 0, time.UTC)
	s := &scripted{inbound: []pgproto3.BackendMessage{
		clockedXLogData(1, "a transaction", primary),
		clockedKeepalive(2000, primary.Add(10*time.Second)),
		keepalive(3000, false), // no clock
		xlogData(4, "another transaction"),
	}}
	c := s.conn()
	received := primary.Add(3 * time.Second)
	c.now = func() time.Time { return received }
	ctx := context.Background()

	if sent, got := c.ServerClock(); !sent.IsZero() || !got.IsZero() {
		t.Fatalf("before anything arrived: %v, %v; want both zero", sent, got)
	}
	if _, err := c.Next(ctx); err != nil {
		t.Fatal(err)
	}
	sent, got := c.ServerClock()
	if !sent.Equal(primary) || !got.Equal(received) {
		t.Errorf("after the first transaction: sent %v received %v, want %v and %v", sent, got, primary, received)
	}

	received = primary.Add(12 * time.Second)
	if _, err := c.Next(ctx); err != nil {
		t.Fatal(err)
	}
	sent, got = c.ServerClock()
	if want := primary.Add(10 * time.Second); !sent.Equal(want) || !got.Equal(received) {
		t.Errorf("after the keepalives: sent %v received %v, want %v and %v", sent, got, want, received)
	}
}

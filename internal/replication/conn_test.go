package replication

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// scripted drives a Conn from a fixed sequence of server messages and records
// every standby status update it sends back.
type scripted struct {
	inbound []pgproto3.BackendMessage
	at      int
	sent    []uint64 // the LSN in each status update, in order
	fail    error
}

func (s *scripted) recv(ctx context.Context) (pgproto3.BackendMessage, error) {
	if s.at >= len(s.inbound) {
		return nil, io.EOF
	}
	m := s.inbound[s.at]
	s.at++
	return m, nil
}

func (s *scripted) send(buf []byte) error {
	if s.fail != nil {
		return s.fail
	}
	// buf is an encoded CopyData: 'd', length(4), then the body. The body is a
	// standby status update, whose first field after the type byte is the
	// written position.
	body := buf[5:]
	if body[0] != standbyStatusID {
		return errors.New("not a standby status update")
	}
	s.sent = append(s.sent, binary.BigEndian.Uint64(body[1:9]))
	return nil
}

func (s *scripted) conn() *Conn {
	c := newConn(s.recv, s.send, func(string) error { return nil }, func(context.Context) error { return nil })
	c.now = func() time.Time { return time.Unix(1_700_000_000, 0) }
	return c
}

func copyData(b []byte) *pgproto3.CopyData { return &pgproto3.CopyData{Data: b} }

func keepalive(walEnd uint64, replyRequested bool) *pgproto3.CopyData {
	b := make([]byte, 0, keepaliveSize)
	b = append(b, keepaliveID)
	b = binary.BigEndian.AppendUint64(b, walEnd)
	b = binary.BigEndian.AppendUint64(b, 0) // server clock: unset, so says nothing
	if replyRequested {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	return copyData(b)
}

func xlogData(walStart uint64, payload string) *pgproto3.CopyData {
	b := make([]byte, 0, xlogDataHeader+len(payload))
	b = append(b, xlogDataID)
	b = binary.BigEndian.AppendUint64(b, walStart)
	b = binary.BigEndian.AppendUint64(b, walStart+uint64(len(payload)))
	b = binary.BigEndian.AppendUint64(b, 0)
	return copyData(append(b, payload...))
}

// THE rule this package exists to hold.
//
// A keepalive carries the server's walEnd, and replying with it is the obvious
// implementation. It would tell the server that everything up to walEnd is
// durably stored -- so the server frees that WAL -- when the ledger may hold
// none of it. The reply must carry only what Confirm was actually given.
func TestKeepaliveReplyNeverReportsBeyondWhatWasConfirmed(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{
		keepalive(5000, true),     // nothing confirmed yet
		xlogData(6000, "ignored"), // stop, so the test can confirm
		keepalive(9000, true),     // after confirming 100
		keepalive(9500, false),    // must produce no reply at all
		xlogData(9600, "second"),
	}}
	c := s.conn()
	ctx := context.Background()

	if _, err := c.Next(ctx); err != nil { // consumes the first keepalive, returns the XLogData
		t.Fatalf("Next: %v", err)
	}
	if len(s.sent) != 1 {
		t.Fatalf("expected one reply to the first keepalive, got %d", len(s.sent))
	}
	if s.sent[0] != 0 {
		t.Errorf("with nothing confirmed, the keepalive reply reported %d; it must report 0. "+
			"Reporting the server's walEnd (5000) is the silent-data-loss bug this test exists for",
			s.sent[0])
	}

	if err := c.Confirm(ctx, 100); err != nil {
		t.Fatalf("Confirm: %v", err)
	}
	if _, err := c.Next(ctx); err != nil {
		t.Fatalf("Next: %v", err)
	}

	// Confirm(100) itself sends one, then the second keepalive is answered.
	if got := s.sent; len(got) != 3 {
		t.Fatalf("expected 3 status updates (keepalive, confirm, keepalive), got %v", got)
	}
	if s.sent[2] != 100 {
		t.Errorf("the keepalive reply reported %d; only the confirmed position (100) is permitted. "+
			"The keepalive offered 9000", s.sent[2])
	}
	for i, lsn := range s.sent {
		if lsn > 100 {
			t.Errorf("status update %d reported %d, beyond anything ever confirmed", i, lsn)
		}
	}
}

func TestKeepaliveWithoutReplyRequestedIsSilent(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{
		keepalive(5000, false),
		xlogData(6000, "payload"),
	}}
	if _, err := s.conn().Next(context.Background()); err != nil {
		t.Fatalf("Next: %v", err)
	}
	if len(s.sent) != 0 {
		t.Errorf("a keepalive that did not request a reply produced %d status update(s)", len(s.sent))
	}
}

func TestNextReturnsTheXLogDataPayload(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{xlogData(42, "a pgoutput message")}}
	got, err := s.conn().Next(context.Background())
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if string(got) != "a pgoutput message" {
		t.Errorf("payload = %q; the 25-byte header must be stripped and nothing else", got)
	}
}

func TestConfirmNeverMovesBackwards(t *testing.T) {
	s := &scripted{}
	c := s.conn()
	ctx := context.Background()

	for _, lsn := range []uint64{100, 250, 90, 250, 40} {
		if err := c.Confirm(ctx, lsn); err != nil {
			t.Fatalf("Confirm(%d): %v", lsn, err)
		}
	}
	want := []uint64{100, 250, 250, 250, 250}
	for i := range want {
		if s.sent[i] != want[i] {
			t.Errorf("status update %d reported %d, want %d; a later, smaller acknowledgement "+
				"must not ask the server to rewind", i, s.sent[i], want[i])
		}
	}
}

func TestAFailedKeepaliveReplyIsTerminal(t *testing.T) {
	s := &scripted{
		inbound: []pgproto3.BackendMessage{keepalive(5000, true), xlogData(6000, "unreached")},
		fail:    errors.New("socket gone"),
	}
	if _, err := s.conn().Next(context.Background()); err == nil {
		t.Error("Next returned no error after the keepalive reply failed; a connection the " +
			"server is about to drop must not look like a healthy stream")
	}
}

func TestCopyDoneEndsTheStream(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{&pgproto3.CopyDone{}}}
	if _, err := s.conn().Next(context.Background()); !errors.Is(err, io.EOF) {
		t.Errorf("err = %v, want io.EOF", err)
	}
}

func TestAnUnexpectedMessageIsTerminalRatherThanSkipped(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{
		&pgproto3.DataRow{Values: [][]byte{[]byte("x")}},
		xlogData(1, "would be reached if the row were skipped"),
	}}
	if _, err := s.conn().Next(context.Background()); err == nil {
		t.Error("an unrecognised backend message was stepped over; a stream that skips what " +
			"it cannot read produces evidence that is silently short")
	}
}

func TestNoticesAndParameterStatusAreNotEvidence(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{
		&pgproto3.NoticeResponse{Message: "a notice"},
		&pgproto3.ParameterStatus{Name: "TimeZone", Value: "UTC"},
		xlogData(7, "the real payload"),
	}}
	got, err := s.conn().Next(context.Background())
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if string(got) != "the real payload" {
		t.Errorf("payload = %q", got)
	}
}

func TestPlainIdentifierRefusesInjection(t *testing.T) {
	for _, bad := range []string{"", "slot; SELECT 1", "Slot", "slot name", "sl-ot", "slot'"} {
		if err := plainIdentifier("slot", bad); err == nil {
			t.Errorf("plainIdentifier accepted %q, which is interpolated into SQL that has no "+
				"placeholder support", bad)
		}
	}
	for _, ok := range []string{"quell", "quell_slot_1", "s0"} {
		if err := plainIdentifier("slot", ok); err != nil {
			t.Errorf("plainIdentifier rejected the legal slot name %q: %v", ok, err)
		}
	}
}

func TestFormatLSNSplitsIntoTwoHalves(t *testing.T) {
	// PostgreSQL writes a position as two 32-bit halves in hex. 0/0 is the
	// request to start from the slot's own confirmed position.
	for _, tc := range []struct {
		lsn  uint64
		want string
	}{
		{0, "0/0"},
		{0x16B3748, "0/16B3748"},
		{0x1_00000000, "1/0"},
		{0xABC_DEADBEEF, "ABC/DEADBEEF"},
	} {
		if got := formatLSN(tc.lsn); got != tc.want {
			t.Errorf("formatLSN(%#x) = %s, want %s", tc.lsn, got, tc.want)
		}
	}
}

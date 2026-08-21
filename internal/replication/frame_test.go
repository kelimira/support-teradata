package replication

import (
	"encoding/binary"
	"strings"
	"testing"
	"time"
)

func TestParseFrameReadsXLogData(t *testing.T) {
	f, err := parseFrame(xlogData(0x1000, "message bytes").Data)
	if err != nil {
		t.Fatalf("parseFrame: %v", err)
	}
	if f.kind != kindXLogData {
		t.Errorf("kind = %v, want kindXLogData", f.kind)
	}
	if f.walStart != 0x1000 {
		t.Errorf("walStart = %#x, want 0x1000", f.walStart)
	}
	if string(f.payload) != "message bytes" {
		t.Errorf("payload = %q", f.payload)
	}
}

// An XLogData with no payload is legal in the sense that the header is complete.
// It is worth pinning because the boundary is where an off-by-one in the header
// size would show, and a header size that is one too small silently prepends a
// byte of the clock field to every message the decoder sees.
func TestParseFrameAcceptsAnEmptyXLogDataPayload(t *testing.T) {
	f, err := parseFrame(xlogData(1, "").Data)
	if err != nil {
		t.Fatalf("parseFrame: %v", err)
	}
	if len(f.payload) != 0 {
		t.Errorf("payload = %q, want empty; the header is exactly %d bytes", f.payload, xlogDataHeader)
	}
}

func TestParseFrameReadsKeepalive(t *testing.T) {
	for _, want := range []bool{true, false} {
		f, err := parseFrame(keepalive(0x2000, want).Data)
		if err != nil {
			t.Fatalf("parseFrame: %v", err)
		}
		if f.kind != kindKeepalive {
			t.Errorf("kind = %v, want kindKeepalive", f.kind)
		}
		if f.walEnd != 0x2000 {
			t.Errorf("walEnd = %#x, want 0x2000", f.walEnd)
		}
		if f.replyRequested != want {
			t.Errorf("replyRequested = %v, want %v", f.replyRequested, want)
		}
	}
}

// The same discipline as internal/pgoutput's consumption check, one layer down:
// a frame that is not the size the protocol fixes is a frame we do not
// understand, and reading a payload at an offset that has silently moved
// produces evidence that is well-formed and wrong.
func TestParseFrameRefusesMalformedFrames(t *testing.T) {
	long := append(keepalive(1, true).Data, 0xAA)
	short := keepalive(1, true).Data[:keepaliveSize-1]

	for name, b := range map[string][]byte{
		"empty":               {},
		"unknown kind":        {'X', 1, 2, 3},
		"keepalive too long":  long,
		"keepalive too short": short,
		"XLogData header cut": xlogData(1, "x").Data[:xlogDataHeader-1],
	} {
		if _, err := parseFrame(b); err == nil {
			t.Errorf("%s: parseFrame accepted %d byte(s) it does not understand", name, len(b))
		}
	}
}

// The wire timestamp is microseconds since 2000-01-01, not since the Unix epoch.
// Thirty years is a large enough error to be obvious once seen and small enough
// to look plausible in a log line, which is why it is pinned to an arithmetic
// identity rather than to a recorded constant.
func TestStandbyStatusUsesThePostgresEpoch(t *testing.T) {
	at := time.Date(2024, 3, 1, 12, 0, 0, 0, time.UTC)
	b := standbyStatus(0xDEAD, at.UnixMicro(), false)

	if len(b) != 34 {
		t.Fatalf("status update is %d bytes, want 34", len(b))
	}
	if b[0] != standbyStatusID {
		t.Errorf("type byte = %q, want %q", rune(b[0]), rune(standbyStatusID))
	}
	// Written, flushed and applied all carry the same position: this client
	// stores evidence durably before reporting anything at all.
	for i, off := range []int{1, 9, 17} {
		if got := binary.BigEndian.Uint64(b[off : off+8]); got != 0xDEAD {
			t.Errorf("position field %d = %#x, want 0xDEAD", i, got)
		}
	}

	gotMicros := int64(binary.BigEndian.Uint64(b[25:33]))
	want := at.Sub(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)).Microseconds()
	if gotMicros != want {
		t.Errorf("timestamp = %d microseconds since 2000-01-01, want %d "+
			"(a Unix-epoch timestamp would be %d)", gotMicros, want, at.UnixMicro())
	}
	if b[33] != 0 {
		t.Errorf("replyRequested = %d, want 0", b[33])
	}
	if b := standbyStatus(1, at.UnixMicro(), true); b[33] != 1 {
		t.Errorf("replyRequested flag not set")
	}
}

func TestParseFrameErrorsNameTheProblem(t *testing.T) {
	_, err := parseFrame([]byte{'Z'})
	if err == nil || !strings.Contains(err.Error(), "Z") {
		t.Errorf("the error for an unknown frame kind should name it: %v", err)
	}
}

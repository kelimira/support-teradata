// Package replication carries pgoutput bytes off a live PostgreSQL.
//
// It fills pgoutput.Transport and nothing more. Everything above it -- decoding,
// enrichment, the ledger -- already works against recorded bytes and stays that
// way; this package is the only one in the tree that opens a socket.
package replication

import (
	"encoding/binary"
	"fmt"
	"time"
)

// Frame kinds on a CopyBoth replication stream. The server sends exactly these
// two; anything else is a protocol change we have not read about, and guessing
// at it is how a stream quietly becomes short.
const (
	xlogDataID  = 'w'
	keepaliveID = 'k'
)

// A standby status update, and the byte that introduces one.
const standbyStatusID = 'r'

// Header sizes, exact. XLogData is the type byte plus three 8-byte fields, and
// then the payload. A keepalive is the type byte, two 8-byte fields and a flag,
// and is the whole frame -- there is no payload, so its length is not a floor
// but an equality.
const (
	xlogDataHeader = 1 + 8 + 8 + 8 // 25
	keepaliveSize  = 1 + 8 + 8 + 1 // 18
)

type frameKind int

const (
	kindXLogData frameKind = iota
	kindKeepalive
)

// frame is one CopyData payload, understood.
type frame struct {
	kind frameKind

	// walStart is where this record begins; walEnd is the end of the server's
	// current WAL. Both are carried for both kinds where the protocol supplies
	// them, and neither is ever used as an acknowledgement position. See
	// answerKeepalive in conn.go for why that distinction is the whole point.
	walStart uint64
	walEnd   uint64

	// payload is the pgoutput message, for kindXLogData only. It aliases the
	// caller's buffer: this package does not copy, and Next hands it straight to
	// a decoder that reads it before the next receive overwrites anything.
	payload []byte

	// replyRequested is set on a keepalive the server wants answered. Leaving it
	// unanswered gets the connection dropped.
	replyRequested bool

	// serverClock is the primary's clock when it sent the frame, in
	// microseconds since 2000-01-01 UTC, as both kinds carry it. It measures
	// how far behind the primary this client reads (Conn.ServerClock) and
	// nothing else: it never reaches evidence, whose every timestamp comes
	// from the transaction's own commit record, so that a replayed capture
	// reads the same as a live one.
	serverClock int64
}

// parseFrame reads one CopyData payload.
//
// Lengths are checked as equalities wherever the protocol fixes them, for the
// same reason internal/pgoutput refuses a message with unread bytes: a frame
// that is longer than we understand is a frame we do not understand. Accepting
// it means reading a payload at an offset that has silently moved, which
// produces evidence that is well-formed and wrong -- the failure mode this
// project exists to make impossible.
func parseFrame(b []byte) (frame, error) {
	if len(b) == 0 {
		return frame{}, fmt.Errorf("empty CopyData frame")
	}

	switch b[0] {
	case xlogDataID:
		if len(b) < xlogDataHeader {
			return frame{}, fmt.Errorf(
				"XLogData frame is %d byte(s); its header alone is %d", len(b), xlogDataHeader)
		}
		return frame{
			kind:        kindXLogData,
			walStart:    binary.BigEndian.Uint64(b[1:9]),
			walEnd:      binary.BigEndian.Uint64(b[9:17]),
			serverClock: int64(binary.BigEndian.Uint64(b[17:25])),
			payload:     b[xlogDataHeader:],
		}, nil

	case keepaliveID:
		if len(b) != keepaliveSize {
			return frame{}, fmt.Errorf(
				"keepalive frame is %d byte(s), not %d; a frame that is not the size the "+
					"protocol fixes is not understood", len(b), keepaliveSize)
		}
		return frame{
			kind:           kindKeepalive,
			walEnd:         binary.BigEndian.Uint64(b[1:9]),
			serverClock:    int64(binary.BigEndian.Uint64(b[9:17])),
			replyRequested: b[17] != 0,
		}, nil
	}

	return frame{}, fmt.Errorf(
		"unknown CopyData frame kind %q; the stream carries only %q and %q",
		rune(b[0]), rune(xlogDataID), rune(keepaliveID))
}

// pgEpoch is 2000-01-01 UTC in Unix seconds. PostgreSQL protocol timestamps are
// microseconds from there, not from the Unix epoch -- a difference of thirty
// years, which is large enough to be obvious and small enough to look plausible.
const pgEpoch = 946684800

// serverTime is a protocol timestamp as a time. Zero for zero: a server that
// did not fill the field has said nothing about its clock.
func serverTime(micros int64) time.Time {
	if micros == 0 {
		return time.Time{}
	}
	return time.Unix(pgEpoch, 0).Add(time.Duration(micros) * time.Microsecond).UTC()
}

// standbyStatus builds the message that tells the server how far it may release
// WAL. Write, flush and apply all carry the same position: this client stores
// evidence durably before anything is reported at all, so there is no state in
// which the three legitimately differ.
func standbyStatus(lsn uint64, unixMicros int64, replyRequested bool) []byte {
	b := make([]byte, 0, 34)
	b = append(b, standbyStatusID)
	b = binary.BigEndian.AppendUint64(b, lsn) // written
	b = binary.BigEndian.AppendUint64(b, lsn) // flushed
	b = binary.BigEndian.AppendUint64(b, lsn) // applied
	b = binary.BigEndian.AppendUint64(b, uint64(unixMicros-pgEpoch*1_000_000))
	if replyRequested {
		return append(b, 1)
	}
	return append(b, 0)
}

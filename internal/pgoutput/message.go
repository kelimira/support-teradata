// Package pgoutput decodes PostgreSQL's native logical replication protocol.
//
// This is the production decode path, and the reason it replaces
// internal/capture rather than sitting beside it: `test_decoding` emits text
// meant for humans, and two things the product needs are simply absent from it.
// The Relation message here carries a per-column KEY FLAG and the relation's
// replica identity setting, so the key is read rather than guessed — the text
// plugin marks no column as the key, which forced an inference from the column
// being named "id" and quietly changed feature values on any table where it was
// not. And a timestamp arrives as a fixed-width integer rather than a rendered
// string in the server's timezone.
//
// THE GRAMMAR HERE WAS MEASURED, NOT READ FROM DOCUMENTATION. Every message
// shape is taken from bytes captured off a live PostgreSQL 15 and committed as
// testdata/pgoutput/capture.hex. The prototype this project replaces requested
// pgoutput and fed its bytes to a text parser, and nobody noticed for months;
// writing this from a specification would repeat the same class of error one
// level down.
package pgoutput

import (
	"encoding/binary"
	"fmt"
	"time"
)

// Type identifies a protocol message. The byte values are the wire format.
type Type byte

const (
	TypeBegin    Type = 'B'
	TypeCommit   Type = 'C'
	TypeRelation Type = 'R'
	TypeInsert   Type = 'I'
	TypeUpdate   Type = 'U'
	TypeDelete   Type = 'D'
	TypeTruncate Type = 'T'

	// Protocol version 1 defines three further messages. None carries a row
	// change, and all three arrive unbidden: refusing them stops the pipeline on
	// ordinary schemas.
	//
	// TypeTyp precedes the Relation message for every column of a user-defined
	// type -- an enum, a domain, a composite, or anything from an extension such
	// as citext or PostGIS. Measured on a live PostgreSQL 15: adding one enum
	// column to a table made the stream emit B, Y, R, I, C, and the decoder
	// errored on the Y. A single `status` enum column would have stopped the
	// production decode path.
	TypeTyp    Type = 'Y'
	TypeOrigin Type = 'O'
	TypeMsg    Type = 'M'
)

// postgresEpoch is 2000-01-01 UTC. Protocol timestamps are microseconds from
// there, not from the Unix epoch; reading them as Unix time is off by thirty
// years and lands every commit in 1970, which sorts correctly and is therefore
// easy to miss.
var postgresEpoch = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

// Begin opens a transaction.
type Begin struct {
	FinalLSN   uint64
	CommitTime time.Time
	XID        uint32
}

// Commit closes one. CommitLSN identifies the transaction; EndLSN is where the
// stream may resume.
type Commit struct {
	Flags      uint8
	CommitLSN  uint64
	EndLSN     uint64
	CommitTime time.Time
}

// Column describes one column of a relation.
type Column struct {
	// Key is true when this column is part of the relation's replica identity —
	// what a DELETE will actually carry. Read from the stream, never inferred.
	Key bool

	Name    string
	TypeOID uint32
	TypeMod int32
}

// Relation describes a table, and arrives before any change to it. Insert,
// Update, Delete and Truncate carry only the OID, so a decoder that does not
// keep these cannot name a table at all.
type Relation struct {
	OID             uint32
	Namespace       string
	Name            string
	ReplicaIdentity byte
	Columns         []Column
}

// KeyColumns returns the names of the columns forming the replica identity.
func (r Relation) KeyColumns() []string {
	var out []string
	for _, c := range r.Columns {
		if c.Key {
			out = append(out, c.Name)
		}
	}
	return out
}

// TupleKind distinguishes the tuples a change can carry.
type TupleKind byte

const (
	// TupleNew is the row after the change.
	TupleNew TupleKind = 'N'
	// TupleKey is the replica identity only, which is what a DELETE carries
	// under the default replica identity.
	TupleKey TupleKind = 'K'
	// TupleOld is the full previous row, sent only under REPLICA IDENTITY FULL.
	TupleOld TupleKind = 'O'
)

// ColumnValue is one column of a tuple.
//
// Null and Unchanged are separate, and neither is an empty string. An unchanged
// TOAST value means the column was not transmitted because it did not change —
// treating that as NULL would report a deletion of data that is still present.
type ColumnValue struct {
	Null      bool
	Unchanged bool
	Text      string
}

// Tuple is a row as the protocol carries it.
type Tuple struct {
	Kind   TupleKind
	Values []ColumnValue
}

// Insert, Update and Delete are the row changes.
type Insert struct {
	RelationOID uint32
	New         Tuple
}

type Update struct {
	RelationOID uint32

	// Old is present only when the key changed, or under REPLICA IDENTITY FULL.
	// Absent otherwise, which is the common case.
	Old *Tuple
	New Tuple
}

type Delete struct {
	RelationOID uint32

	// Old carries whatever identity the relation's replica identity provides —
	// TupleKey for the default, TupleOld for FULL.
	Old Tuple
}

// Typ describes a user-defined type. Carried for completeness; nothing in the
// evidence path needs it, because values arrive as text regardless.
type Typ struct {
	OID       uint32
	Namespace string
	Name      string
}

// Origin identifies where a replicated change came from, on a source that is
// itself a subscriber. Recorded rather than dropped: evidence about provenance
// is exactly the kind of thing a later question asks for.
type Origin struct {
	CommitLSN uint64
	Name      string
}

// Msg is a logical message emitted by pg_logical_emit_message. It carries no row
// change, so the evidence path ignores it, but it must not stop the stream.
type Msg struct {
	Transactional bool
	LSN           uint64
	Prefix        string
	Content       []byte
}

// Truncate names the relations emptied. It carries NO row counts: the protocol
// has none to give, so a consumer that needs a count must ask the catalog.
type Truncate struct {
	Options      uint8
	RelationOIDs []uint32
}

// reader walks a message body, refusing to run past its end.
//
// Every read is bounds-checked rather than trusting a length the stream
// supplied. A truncated or malformed message is evidence about the source, and
// the honest response is an error naming what was expected — a panic in a
// decoder makes a bad byte indistinguishable from a bug in the product.
type reader struct {
	b   []byte
	pos int
}

func (r *reader) need(n int, what string) error {
	if r.pos+n > len(r.b) {
		return fmt.Errorf("truncated message: need %d byte(s) for %s at offset %d, have %d",
			n, what, r.pos, len(r.b)-r.pos)
	}
	return nil
}

// done reports whether the whole message was consumed.
//
// WITHOUT THIS, ONE CORRUPT BYTE PRODUCES VALID, ACCEPTED, WRONG EVIDENCE.
// Measured: changing a TRUNCATE's relation count from 1 to 0 leaves four bytes
// unread, records ZERO changes for a transaction that emptied a table, and the
// envelope passes Validate. Flipping an UPDATE's tuple-kind byte from 'K' to 'N'
// makes the decoder read the OLD tuple as the new one, discard the real new
// tuple, and emit a key-tuple NULL placeholder as an asserted SQL NULL.
//
// Both violate the invariant that evidence is never silently dropped, and both
// were accepted before this existed. The rule is already stated one layer up for
// the envelope wire format -- "nothing may follow the object on a line" -- and
// was simply absent from the decoder beneath it.
//
// Trailing bytes are therefore an error, not a tolerance. A message the decoder
// does not fully understand is a message it has not decoded.
func (r *reader) done(what string) error {
	if r.pos != len(r.b) {
		return fmt.Errorf("%s message has %d unread byte(s) after decoding %d of %d; "+
			"a partially understood message is not decoded", what, len(r.b)-r.pos, r.pos, len(r.b))
	}
	return nil
}

func (r *reader) uint8(what string) (uint8, error) {
	if err := r.need(1, what); err != nil {
		return 0, err
	}
	v := r.b[r.pos]
	r.pos++
	return v, nil
}

func (r *reader) uint16(what string) (uint16, error) {
	if err := r.need(2, what); err != nil {
		return 0, err
	}
	v := binary.BigEndian.Uint16(r.b[r.pos:])
	r.pos += 2
	return v, nil
}

func (r *reader) uint32(what string) (uint32, error) {
	if err := r.need(4, what); err != nil {
		return 0, err
	}
	v := binary.BigEndian.Uint32(r.b[r.pos:])
	r.pos += 4
	return v, nil
}

func (r *reader) uint64(what string) (uint64, error) {
	if err := r.need(8, what); err != nil {
		return 0, err
	}
	v := binary.BigEndian.Uint64(r.b[r.pos:])
	r.pos += 8
	return v, nil
}

// timestamp reads a protocol timestamp: microseconds since 2000-01-01 UTC.
func (r *reader) timestamp(what string) (time.Time, error) {
	v, err := r.uint64(what)
	if err != nil {
		return time.Time{}, err
	}
	return postgresEpoch.Add(time.Duration(int64(v)) * time.Microsecond), nil
}

// str reads a null-terminated string, refusing one with no terminator rather
// than returning the rest of the buffer.
func (r *reader) str(what string) (string, error) {
	for i := r.pos; i < len(r.b); i++ {
		if r.b[i] == 0 {
			s := string(r.b[r.pos:i])
			r.pos = i + 1
			return s, nil
		}
	}
	return "", fmt.Errorf("unterminated string reading %s at offset %d", what, r.pos)
}

func (r *reader) tuple(what string) (Tuple, error) {
	var t Tuple
	n, err := r.uint16(what + " column count")
	if err != nil {
		return t, err
	}
	// Capped rather than trusted. n is a uint16 straight off the wire, read
	// before a single byte of the tuple is: an 8-byte message claiming 65,535
	// columns allocated 1.5 MB before the bounds check rejected it, a 196,705x
	// amplification. The Truncate path already uses append with no
	// pre-allocation, so the same hazard was handled safely in one place and not
	// the other.
	const plausibleColumns = 64
	capacity := int(n)
	if capacity > plausibleColumns {
		capacity = plausibleColumns
	}
	t.Values = make([]ColumnValue, 0, capacity)
	// The descriptions below are formatted only on the way to an error. This
	// loop runs for every column of every row, and formatting three of them
	// per column was a tenth of the agent's CPU on a large transaction.
	for i := 0; i < int(n); i++ {
		if r.pos+1 > len(r.b) {
			_, err := r.uint8(fmt.Sprintf("%s column %d kind", what, i))
			return t, err
		}
		kind := r.b[r.pos]
		r.pos++
		switch kind {
		case 'n':
			t.Values = append(t.Values, ColumnValue{Null: true})
		case 'u':
			t.Values = append(t.Values, ColumnValue{Unchanged: true})
		case 't':
			if r.pos+4 > len(r.b) {
				_, err := r.uint32(fmt.Sprintf("%s column %d length", what, i))
				return t, err
			}
			length := binary.BigEndian.Uint32(r.b[r.pos:])
			r.pos += 4
			// Guarded before the int conversion. On a 32-bit build int(length)
			// for a length near 2^32 is negative, and a negative bound passes
			// the check below before the slice expression panics — turning a bad
			// byte into a crash, which the package's own contract says must not
			// happen. The product is built for 64-bit today; this costs one
			// comparison and removes the question.
			if uint64(length) > uint64(len(r.b)) {
				return t, fmt.Errorf("%s column %d claims %d bytes, the whole message is %d",
					what, i, length, len(r.b))
			}
			if r.pos+int(length) > len(r.b) {
				return t, r.need(int(length), fmt.Sprintf("%s column %d value", what, i))
			}
			t.Values = append(t.Values, ColumnValue{Text: string(r.b[r.pos : r.pos+int(length)])})
			r.pos += int(length)
		default:
			return t, fmt.Errorf("%s column %d has unknown kind %q", what, i, rune(kind))
		}
	}
	return t, nil
}

// Decode turns one protocol message into its typed form.
//
// An unknown message type is an error rather than a skip. The protocol gains
// message types between versions, and silently ignoring one would drop evidence
// while reporting success — the failure mode this whole package exists to avoid.
func Decode(msg []byte) (any, error) {
	if len(msg) == 0 {
		return nil, fmt.Errorf("empty message")
	}
	r := &reader{b: msg, pos: 1}

	switch Type(msg[0]) {
	case TypeBegin:
		var m Begin
		var err error
		if m.FinalLSN, err = r.uint64("begin final lsn"); err != nil {
			return nil, err
		}
		if m.CommitTime, err = r.timestamp("begin commit time"); err != nil {
			return nil, err
		}
		if m.XID, err = r.uint32("begin xid"); err != nil {
			return nil, err
		}
		return m, r.done("begin")

	case TypeCommit:
		var m Commit
		var err error
		if m.Flags, err = r.uint8("commit flags"); err != nil {
			return nil, err
		}
		if m.CommitLSN, err = r.uint64("commit lsn"); err != nil {
			return nil, err
		}
		if m.EndLSN, err = r.uint64("commit end lsn"); err != nil {
			return nil, err
		}
		if m.CommitTime, err = r.timestamp("commit time"); err != nil {
			return nil, err
		}
		return m, r.done("commit")

	case TypeRelation:
		var m Relation
		var err error
		if m.OID, err = r.uint32("relation oid"); err != nil {
			return nil, err
		}
		if m.Namespace, err = r.str("relation namespace"); err != nil {
			return nil, err
		}
		if m.Name, err = r.str("relation name"); err != nil {
			return nil, err
		}
		if m.ReplicaIdentity, err = r.uint8("replica identity"); err != nil {
			return nil, err
		}
		n, err := r.uint16("relation column count")
		if err != nil {
			return nil, err
		}
		for i := 0; i < int(n); i++ {
			var c Column
			flags, err := r.uint8(fmt.Sprintf("column %d flags", i))
			if err != nil {
				return nil, err
			}
			c.Key = flags&1 != 0
			if c.Name, err = r.str(fmt.Sprintf("column %d name", i)); err != nil {
				return nil, err
			}
			if c.TypeOID, err = r.uint32(fmt.Sprintf("column %d type", i)); err != nil {
				return nil, err
			}
			mod, err := r.uint32(fmt.Sprintf("column %d typmod", i))
			if err != nil {
				return nil, err
			}
			c.TypeMod = int32(mod)
			m.Columns = append(m.Columns, c)
		}
		return m, r.done("relation")

	case TypeInsert:
		var m Insert
		var err error
		if m.RelationOID, err = r.uint32("insert relation oid"); err != nil {
			return nil, err
		}
		kind, err := r.uint8("insert tuple kind")
		if err != nil {
			return nil, err
		}
		if TupleKind(kind) != TupleNew {
			return nil, fmt.Errorf("insert carries tuple kind %q, expected %q", rune(kind), rune(TupleNew))
		}
		if m.New, err = r.tuple("insert new"); err != nil {
			return nil, err
		}
		m.New.Kind = TupleNew
		return m, r.done("insert")

	case TypeUpdate:
		var m Update
		var err error
		if m.RelationOID, err = r.uint32("update relation oid"); err != nil {
			return nil, err
		}
		kind, err := r.uint8("update tuple kind")
		if err != nil {
			return nil, err
		}
		if TupleKind(kind) == TupleKey || TupleKind(kind) == TupleOld {
			old, err := r.tuple("update old")
			if err != nil {
				return nil, err
			}
			old.Kind = TupleKind(kind)
			m.Old = &old
			if kind, err = r.uint8("update new tuple kind"); err != nil {
				return nil, err
			}
		}
		if TupleKind(kind) != TupleNew {
			return nil, fmt.Errorf("update carries tuple kind %q where the new tuple was expected", rune(kind))
		}
		if m.New, err = r.tuple("update new"); err != nil {
			return nil, err
		}
		m.New.Kind = TupleNew
		return m, r.done("update")

	case TypeDelete:
		var m Delete
		var err error
		if m.RelationOID, err = r.uint32("delete relation oid"); err != nil {
			return nil, err
		}
		kind, err := r.uint8("delete tuple kind")
		if err != nil {
			return nil, err
		}
		if TupleKind(kind) != TupleKey && TupleKind(kind) != TupleOld {
			return nil, fmt.Errorf("delete carries tuple kind %q, expected %q or %q",
				rune(kind), rune(TupleKey), rune(TupleOld))
		}
		if m.Old, err = r.tuple("delete old"); err != nil {
			return nil, err
		}
		m.Old.Kind = TupleKind(kind)
		return m, r.done("delete")

	case TypeTyp:
		var m Typ
		var err error
		if m.OID, err = r.uint32("type oid"); err != nil {
			return nil, err
		}
		if m.Namespace, err = r.str("type namespace"); err != nil {
			return nil, err
		}
		if m.Name, err = r.str("type name"); err != nil {
			return nil, err
		}
		return m, r.done("type")

	case TypeOrigin:
		var m Origin
		var err error
		if m.CommitLSN, err = r.uint64("origin commit lsn"); err != nil {
			return nil, err
		}
		if m.Name, err = r.str("origin name"); err != nil {
			return nil, err
		}
		return m, r.done("origin")

	case TypeMsg:
		var m Msg
		flags, err := r.uint8("message flags")
		if err != nil {
			return nil, err
		}
		m.Transactional = flags&1 != 0
		if m.LSN, err = r.uint64("message lsn"); err != nil {
			return nil, err
		}
		if m.Prefix, err = r.str("message prefix"); err != nil {
			return nil, err
		}
		length, err := r.uint32("message content length")
		if err != nil {
			return nil, err
		}
		if err := r.need(int(length), "message content"); err != nil {
			return nil, err
		}
		m.Content = append([]byte(nil), r.b[r.pos:r.pos+int(length)]...)
		r.pos += int(length)
		return m, r.done("message")

	case TypeTruncate:
		var m Truncate
		n, err := r.uint32("truncate relation count")
		if err != nil {
			return nil, err
		}
		if m.Options, err = r.uint8("truncate options"); err != nil {
			return nil, err
		}
		for i := 0; i < int(n); i++ {
			oid, err := r.uint32(fmt.Sprintf("truncate relation %d", i))
			if err != nil {
				return nil, err
			}
			m.RelationOIDs = append(m.RelationOIDs, oid)
		}
		return m, r.done("truncate")
	}

	return nil, fmt.Errorf("unknown message type %q (0x%02x)", rune(msg[0]), msg[0])
}

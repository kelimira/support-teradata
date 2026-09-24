package evidence

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// The wire format is NDJSON: one envelope per line, no blank lines.
//
// Byte-stability is a requirement, not a nicety. The replay fitness function is
// that identical evidence plus an identical ruleset yields an identical result,
// and that only holds if the evidence itself has exactly one rendering. Two
// things are therefore fixed here: HTML escaping is off, and map keys are
// emitted in sorted order (encoding/json already does this for maps).

// Marshal renders one envelope in canonical form, without a trailing newline.
func Marshal(e Envelope) ([]byte, error) {
	line, err := MarshalLine(e)
	if err != nil {
		return nil, err
	}
	return line[:len(line)-1], nil
}

// MarshalLine is Marshal with the newline that ends an NDJSON record, in one
// buffer. A ledger writes exactly this, and appending the newline to
// Marshal's result copies the whole transaction a second time: on a
// transaction of a million rows that copy alone is ~100 MB.
func MarshalLine(e Envelope) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(e); err != nil {
		return nil, fmt.Errorf("marshal envelope %s: %w", e.LogicalID(), err)
	}
	// Encode ends every value with exactly one newline; the canonical form is
	// the bytes before it.
	return buf.Bytes(), nil
}

// Unmarshal parses one canonical envelope. It does not validate; callers decide
// whether an invalid envelope is a hard error or a recorded capture warning.
func Unmarshal(b []byte) (Envelope, error) {
	var e Envelope
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&e); err != nil {
		return Envelope{}, fmt.Errorf("unmarshal envelope: %w", err)
	}

	// Anything after the object is a torn or concatenated record. Decoding the
	// first object and discarding the rest would drop a whole transaction with
	// no error, which is the loss this package exists to prevent: two canonical
	// envelopes that lost the newline between them would read back as one.
	if dec.More() {
		return Envelope{}, fmt.Errorf("unmarshal envelope: trailing data after the object; a record may have been concatenated or truncated")
	}
	return e, nil
}

// WriteLine writes what MarshalLine returns, byte for byte, without ever
// holding more than one change's encoding in memory, and reports how many
// bytes it wrote.
//
// A transaction is one line, and MarshalLine builds that line in a buffer
// that grows by doubling: for a million-row DELETE, ~100 MB of JSON in a
// buffer of up to twice that, beside the million decoded changes it was made
// from. That was the largest thing the agent held while writing a large
// transaction to its ledger. Written change by change, it holds one.
//
// The line is the envelope's encoding with its changes array spliced in
// element by element. encoding/json encodes a slice element exactly as it
// encodes the same value alone, so the bytes are the same; the tests hold it
// to that over the corpus.
func WriteLine(w io.Writer, e Envelope) (int64, error) {
	if e.Changes == nil {
		line, err := MarshalLine(e)
		if err != nil {
			return 0, err
		}
		n, err := w.Write(line)
		return int64(n), err
	}
	changes := e.Changes
	e.Changes = nil
	head, err := MarshalLine(e)
	if err != nil {
		return 0, err
	}
	// Every string value is escaped, so an unescaped quote before "changes"
	// can only be the field's own key.
	const hole = `"changes":null`
	i := bytes.Index(head, []byte(hole))
	if i < 0 {
		return 0, fmt.Errorf("marshal envelope %s: no changes field in its encoding", e.LogicalID())
	}

	var written int64
	write := func(b []byte) error {
		n, err := w.Write(b)
		written += int64(n)
		return err
	}
	if err := write(head[:i+len(hole)-len("null")]); err != nil {
		return written, err
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	buf.WriteByte('[')
	for k := range changes {
		if k > 0 {
			buf.WriteByte(',')
		}
		if err := enc.Encode(changes[k]); err != nil {
			return written, fmt.Errorf("marshal envelope %s: %w", e.LogicalID(), err)
		}
		buf.Truncate(buf.Len() - 1) // Encode's newline
		if buf.Len() >= 32<<10 {
			if err := write(buf.Bytes()); err != nil {
				return written, err
			}
			buf.Reset()
		}
	}
	buf.WriteByte(']')
	if err := write(buf.Bytes()); err != nil {
		return written, err
	}
	return written, write(head[i+len(hole):])
}

// UnmarshalCanonical parses bytes that are already known to be one canonical
// envelope: a record a ledger wrote with Marshal, or one it read back through
// Unmarshal when it opened. It refuses trailing data exactly as Unmarshal
// does, and differs in one respect only: it does not re-check for unknown
// fields, because bytes that passed that check once cannot have grown one.
//
// It exists for memory. Unmarshal needs a json.Decoder for
// DisallowUnknownFields, and a Decoder copies its whole input into a buffer
// of its own, growing it by doubling, before it decodes a byte: measured on a
// one-million-row transaction, 192 MB held beside the decoded result, which
// is the difference between a judged window and an out-of-memory kill.
func UnmarshalCanonical(b []byte) (Envelope, error) {
	var e Envelope
	if err := json.Unmarshal(b, &e); err != nil {
		return Envelope{}, fmt.Errorf("unmarshal envelope: %w", err)
	}
	return e, nil
}

// WriteNDJSON writes envelopes in order, one per line.
func WriteNDJSON(w io.Writer, envelopes []Envelope) error {
	bw := bufio.NewWriter(w)
	for _, e := range envelopes {
		line, err := MarshalLine(e)
		if err != nil {
			return err
		}
		if _, err := bw.Write(line); err != nil {
			return err
		}
	}
	return bw.Flush()
}

// DefaultMaxLineBytes bounds the largest transaction this process will read.
//
// It is expressed as a line limit because the wire format is one transaction
// per line, but what it really bounds is memory: an envelope is a whole
// committed transaction and is held as a single value, and decoded it costs
// several times its wire size in maps, pointers and string headers.
//
// 64 MiB holds roughly 730,000 row-changes. That is measured, not estimated: a
// single-column-key deletion costs about 92 bytes on the wire, so a 100,000 row
// deletion is 8.7 MiB. Wider rows and captured old values cost proportionally
// more, so treat 730,000 as an upper bound for the narrowest case rather than a
// promise. Raising the limit is a memory decision, not a formatting one.
//
// Removing the bound entirely would be worse than a low one: an unbounded
// reader turns a corrupt file with no newline into an out-of-memory crash
// rather than an error naming the line.
//
// For transactions genuinely beyond any sane cap, the answer is streaming
// decode of in-progress transactions rather than a larger buffer. That belongs
// with a live source.
const DefaultMaxLineBytes = 64 << 20

type readConfig struct {
	maxLineBytes int
}

// ReadOption adjusts how a stream is read.
type ReadOption func(*readConfig)

// WithMaxLineBytes overrides the largest transaction that will be read.
func WithMaxLineBytes(n int) ReadOption {
	return func(c *readConfig) { c.maxLineBytes = n }
}

// ReadNDJSON parses envelopes from a stream, reporting the line number on
// failure. Blank lines are skipped; anything else that fails to parse is an
// error rather than a silently dropped record.
func ReadNDJSON(r io.Reader, opts ...ReadOption) ([]Envelope, error) {
	cfg := readConfig{maxLineBytes: DefaultMaxLineBytes}
	for _, opt := range opts {
		opt(&cfg)
	}

	var out []Envelope
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), cfg.maxLineBytes)
	line := 0
	for sc.Scan() {
		line++
		raw := bytes.TrimSpace(sc.Bytes())
		if len(raw) == 0 {
			continue
		}
		e, err := Unmarshal(raw)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		out = append(out, e)
	}
	if err := sc.Err(); err != nil {
		// Name the limit and both remedies. A reader that reports only
		// "token too long" sends whoever is on call into the wrong file.
		if errors.Is(err, bufio.ErrTooLong) {
			return nil, fmt.Errorf(
				"read ndjson: transaction at line %d exceeds the %d byte limit; "+
					"raise it with WithMaxLineBytes if the process can hold the transaction, "+
					"or capture it in smaller units: %w",
				line+1, cfg.maxLineBytes, err)
		}
		return nil, fmt.Errorf("read ndjson: line %d: %w", line+1, err)
	}
	return out, nil
}

// headerEnd is where an envelope's header ends in its canonical encoding:
// the key of the changes array, which follows every field that identifies
// the transaction. Every string value is escaped, so an unescaped quote
// before "changes" can only be the field's own key.
const headerEnd = `,"changes":`

// Header parses the fields that identify a transaction -- source, lineage,
// transaction ref, positions and commit time -- from the start of one
// canonical envelope, without decoding its changes. prefix may be the whole
// record or only its first few kilobytes. countsOnly reports whether the
// record is a counts-only transaction. ok is false when prefix does not reach
// the end of the header.
//
// It exists so a ledger can recognise a redelivered transaction without
// decoding a record that may be as large as the transaction that could not
// be held.
func Header(prefix []byte) (e Envelope, countsOnly, ok bool) {
	i := bytes.Index(prefix, []byte(headerEnd))
	if i < 0 {
		return Envelope{}, false, false
	}
	head := make([]byte, 0, i+1)
	head = append(append(head, prefix[:i]...), '}')
	if err := json.Unmarshal(head, &e); err != nil {
		return Envelope{}, false, false
	}
	rest := prefix[i+len(headerEnd):]
	countsOnly = bytes.HasPrefix(rest, []byte(`null,"counts_only":`))
	return e, countsOnly, true
}

// SameTransaction reports whether two envelopes describe the same committed
// transaction: the same identity, transaction ref, positions and commit time.
// It says nothing about whether they carry the same changes.
func (e Envelope) SameTransaction(o Envelope) bool {
	return e.SchemaVersion == o.SchemaVersion &&
		e.SourceID == o.SourceID && e.SourceType == o.SourceType && e.Lineage == o.Lineage &&
		e.TransactionRef == o.TransactionRef &&
		e.Begin == o.Begin && e.Commit == o.Commit &&
		e.CommitTime.Time().Equal(o.CommitTime.Time())
}

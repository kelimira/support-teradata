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
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(e); err != nil {
		return nil, fmt.Errorf("marshal envelope %s: %w", e.LogicalID(), err)
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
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

// WriteNDJSON writes envelopes in order, one per line.
func WriteNDJSON(w io.Writer, envelopes []Envelope) error {
	bw := bufio.NewWriter(w)
	for _, e := range envelopes {
		line, err := Marshal(e)
		if err != nil {
			return err
		}
		if _, err := bw.Write(append(line, '\n')); err != nil {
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

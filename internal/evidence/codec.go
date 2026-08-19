package evidence

import (
	"bufio"
	"bytes"
	"encoding/json"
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

// ReadNDJSON parses envelopes from a stream, reporting the line number on
// failure. Blank lines are skipped; anything else that fails to parse is an
// error rather than a silently dropped record.
func ReadNDJSON(r io.Reader) ([]Envelope, error) {
	var out []Envelope
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024) // transactions can be large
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
		return nil, fmt.Errorf("read ndjson: %w", err)
	}
	return out, nil
}

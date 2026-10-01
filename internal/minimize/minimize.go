// Package minimize removes customer row contents from evidence before it is
// stored.
//
// A replication stream carries every column of every changed row. quell-stream
// keeps all of it, because its ledger is the evidence and lives on the
// operator's own machine. The agent's ledger is a working file on a customer
// host that a support engineer may be handed, and the detectors do not need
// row contents to decide anything. What they read from a change is exactly
// this:
//
//   - which row it was, compared only for equality (was this deleted row put
//     back?);
//   - the numeric value of a single-column key (are the deleted keys a
//     contiguous prefix, the shape of a retention purge?).
//
// So a minimised change keeps its key columns and nothing else. A key value
// that is an integer stays as it is, because its magnitude is a feature.
// Every other key value is replaced by a keyed hash, which preserves equality
// and nothing more: an email address used as a primary key is never stored.
//
// The claim that this changes no decision is not argued here, it is tested:
// the full corpus is judged with and without minimisation and every finding
// must come out identical.
package minimize

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// hashedPrefix marks a value as a hash. It also guarantees a hashed value can
// never parse as an integer and be mistaken for a numeric key.
const hashedPrefix = "h:"

// minSecretBytes is the shortest secret accepted. A short one makes hashed
// low-entropy keys (a country code, a status) recoverable by enumeration.
const minSecretBytes = 32

// Minimizer rewrites envelopes for one source.
type Minimizer struct {
	key []byte
}

// New derives a per-source hashing key from the service secret. Binding the
// key to the source means the same value in two customers' databases hashes
// differently, so stored hashes cannot be joined across tenants.
func New(secret []byte, sourceID string) (*Minimizer, error) {
	if len(secret) < minSecretBytes {
		return nil, errors.New("minimize: secret must be at least 32 bytes")
	}
	if sourceID == "" {
		return nil, errors.New("minimize: source id is required")
	}
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(sourceID))
	return &Minimizer{key: mac.Sum(nil)}, nil
}

// Envelope returns a copy of e with row contents removed. The input is not
// modified; the result shares no maps with it.
func (m *Minimizer) Envelope(e evidence.Envelope) evidence.Envelope {
	out := e
	out.Changes = make([]evidence.Change, len(e.Changes))
	for i, c := range e.Changes {
		out.Changes[i] = m.Change(c)
	}
	return out
}

// Change returns a copy of one change with row contents removed. Envelope is
// Change applied to every change and nothing else, so a source that applies
// Change to each change as it decodes it produces the same envelope as one
// that applies Envelope at commit, without ever holding the whole transaction
// un-minimised: on a large INSERT that is every column of every row.
func (m *Minimizer) Change(c evidence.Change) evidence.Change {
	out := c
	out.BinaryColumns = nil
	out.Old = nil

	// Under REPLICA IDENTITY FULL the "key" is the whole row, so every value in
	// it is row content, integers included. The detectors already refuse to
	// read a whole-row key as a number, so hashing all of it loses nothing.
	keepIntegers := !c.KeyIsWholeRow
	out.Key = m.values(c.Key, keepIntegers)

	switch {
	case len(c.New) == 0:
		out.New = nil
	case len(c.Key) > 0:
		// The resulting row, reduced to the columns that identify it.
		projected := make(map[string]*string, len(c.Key))
		for col := range c.Key {
			if v, present := c.New[col]; present {
				projected[col] = v
			}
		}
		if len(projected) == 0 {
			// The contract requires a resulting row for INSERT and UPDATE.
			// The key is the row's identity, so it stands in.
			projected = c.Key
		}
		out.New = m.values(projected, keepIntegers)
	default:
		// An INSERT into a relation with no replica identity: nothing says
		// which columns identify the row, so every column is kept and every
		// value hashed, integers too. If this relation is later deleted from
		// by an integer key, the hashed insert will not match it and the
		// refill goes unrecognised. That errs toward a finding, never toward
		// suppressing one, which is the only safe direction to be wrong in.
		out.New = m.values(c.New, false)
	}
	return out
}

func (m *Minimizer) values(in map[string]*string, keepIntegers bool) map[string]*string {
	if in == nil {
		return nil
	}
	out := make(map[string]*string, len(in))
	for col, v := range in {
		switch {
		case v == nil:
			out[col] = nil // SQL NULL stays NULL: absent, NULL and present are three states
		case keepIntegers && isInteger(*v):
			kept := *v
			out[col] = &kept
		default:
			hashed := m.hash(col, *v)
			out[col] = &hashed
		}
	}
	return out
}

// hash binds the column name in, so equal values in different columns do not
// produce equal hashes. 128 bits is ample for equality within one database.
func (m *Minimizer) hash(column, value string) string {
	mac := hmac.New(sha256.New, m.key)
	mac.Write([]byte(column))
	mac.Write([]byte{0})
	mac.Write([]byte(value))
	return hashedPrefix + hex.EncodeToString(mac.Sum(nil)[:16])
}

// isInteger matches exactly what the feature stage accepts as a numeric key.
func isInteger(s string) bool {
	_, err := strconv.ParseInt(s, 10, 64)
	return err == nil
}

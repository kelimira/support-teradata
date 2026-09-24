// Package ledger is the durable record of accepted evidence.
//
// It is where two of the system's invariants stop being sentences in a document
// and become properties with tests: duplicate physical delivery is expected
// while duplicate logical evidence is a defect, and a source may never
// acknowledge a position whose evidence is not durably accepted.
//
// The interface is storage-neutral. An in-memory implementation serves M1 and
// M2, which need no database at all; a persistent one arrives when restart
// safety becomes load-bearing. Both run the same conformance suite, so the
// second is judged against exactly the properties the first established.
//
// Both now exist. `NewMemory` and `OpenFile`, and `OpenFile` is the one a
// process that ACKNOWLEDGES must use.
//
// That is not a style preference. Acknowledging tells PostgreSQL it may destroy
// write-ahead log, and Memory cannot keep the promise the acknowledgement rests
// on: measured against a live server, ten transactions accepted, the process
// restarted, ONE found, 450 deleted rows gone, and a clean verdict issued over
// the survivor (#102). Memory remains correct for replay and for tests, where
// nothing is acknowledged and determinism is the point.
package ledger

import (
	"context"
	"errors"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// ErrInvalidEvidence wraps a validation failure from Accept. A ledger stores
// evidence; it does not repair it.
var ErrInvalidEvidence = errors.New("invalid evidence")

// ErrConflictingEvidence is returned when a transaction arrives under an
// identity that is already stored, carrying different evidence.
//
// Redelivery of the same transaction is expected and reports itself through the
// returned bool. A conflict is a different thing entirely: invariant 3 calls
// duplicate logical evidence a defect, and without this the two are
// indistinguishable to every caller — a genuine identity collision would look
// exactly like a healthy retry.
var ErrConflictingEvidence = errors.New("conflicting evidence under an existing logical id")

// Ledger stores accepted transactions and answers what has been accepted.
//
// Implementations must be safe for concurrent use. Single-writer-per-source is
// a constraint on the pipeline (see docs/design/concurrency.md 6.7), but the ledger is
// shared across sources, so it has to be safe by construction rather than by
// convention.
type Ledger interface {
	// Accept stores a transaction and all of its changes, or none of them.
	// It reports whether this was newly accepted; false means the transaction
	// was already present, which is the expected outcome of redelivery and not
	// an error.
	//
	// An invalid envelope is rejected and stores nothing.
	Accept(ctx context.Context, e evidence.Envelope) (bool, error)

	// Get retrieves accepted evidence by logical id.
	Get(ctx context.Context, logicalID string) (evidence.Envelope, bool, error)

	// Since returns accepted evidence in commit order, strictly after the given
	// position, within one lineage. A limit of zero or less means no limit.
	//
	// Ordering is part of the contract. The recovery boundary and every rolling
	// window depend on it, so an implementation that returns insertion order is
	// wrong even when it happens to agree.
	Since(ctx context.Context, sourceID, lineage string, after evidence.Position, limit int) ([]evidence.Envelope, error)

	// Accepted reports the highest durably accepted position for a lineage, and
	// whether anything has been accepted at all.
	//
	// This is the only authority on what a source may acknowledge. The
	// prototype advanced its replication position on receipt instead, so a
	// crash produced a silent gap — and an attacker able to crash the engine
	// got a free blind window. The second return value exists so that an empty
	// ledger cannot be misread as "acknowledged up to position zero". When the
	// flag is false the position must be the zero value, so that a caller which
	// ignores the flag still cannot acknowledge evidence that does not exist.
	Accepted(ctx context.Context, sourceID, lineage string) (evidence.Position, bool, error)
}

// Meta is what a ledger's index knows about one record without decoding it:
// enough to decide where a window closes, and what it will cost to read.
type Meta struct {
	Ordinal    uint64
	CommitTime time.Time
	// Size is the record's canonical bytes, without the newline: exactly
	// window.Size of the envelope, and what a window's byte budget counts.
	Size int
}

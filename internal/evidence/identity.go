package evidence

import "fmt"

// LogicalID is the deduplication key for a transaction. Physical redelivery is
// expected; two envelopes sharing a LogicalID are the same transaction.
//
// The obvious key — source plus transaction id — is WRONG, and wrong in a way
// that stays hidden for a long time. PostgreSQL transaction ids are 32-bit and
// wrap around, so on a long-lived source the same xid recurs. A ledger keyed on
// it eventually treats an unrelated future transaction as a duplicate of an old
// one and silently drops its evidence. Silent loss that looks like correct
// deduplication is the worst failure an evidence store can have.
//
// Commit position is monotonic and never reused within a lineage, so identity
// is (source, lineage, commit ordinal). Lineage is required precisely because a
// failover can revisit positions the previous history already issued.
func (e Envelope) LogicalID() string {
	return fmt.Sprintf("%s:%s:%016x", e.SourceID, e.Lineage, e.Commit.Ordinal)
}

// ChangeID identifies one change within a transaction. Sequence numbers are
// assigned by capture and are stable across serialization and replay.
func (e Envelope) ChangeID(seq int) string {
	return fmt.Sprintf("%s#%d", e.LogicalID(), seq)
}

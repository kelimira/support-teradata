package evidence

import "fmt"

// Identity components are joined with these. Validate rejects them inside the
// fields that are joined, so a logical id can always be split back apart.
const (
	IDSeparator     = ":"
	ChangeSeparator = "#"
)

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
//
// The parts are joined with IDSeparator, and Validate rejects that character
// inside source_id and lineage. Without that rule the join is ambiguous and the
// same trap reappears through a different door: source "pg.example.com:5432"
// with lineage "1" and source "pg.example.com" with lineage "5432:1" would
// produce the same id, and one transaction's evidence would be dropped as a
// duplicate of the other. "host:port" is the obvious thing to type into a
// source id, so this is a configuration away, not a contrived case.
func (e Envelope) LogicalID() string {
	return fmt.Sprintf("%s%s%s%s%016x",
		e.SourceID, IDSeparator, e.Lineage, IDSeparator, e.Commit.Ordinal)
}

// ChangeID identifies one change within a transaction. Sequence numbers are
// assigned by capture and are stable across serialization and replay.
func (e Envelope) ChangeID(seq int) string {
	return fmt.Sprintf("%s%s%d", e.LogicalID(), ChangeSeparator, seq)
}

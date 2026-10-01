// Package evidence defines the engine-neutral record of a committed database
// transaction. Every other stage negotiates through these types: capture
// produces them, the ledger stores them, replay injects them, features read
// them.
//
// Nothing in this package may be PostgreSQL-specific. Engine differences are
// confined to how a Position and a Lineage are produced, never to their shape.
package evidence

// SchemaVersion is stamped on every envelope. Bump it when the shape changes in
// a way a reader cannot tolerate.
const SchemaVersion = "1"

// SourceType names the engine an envelope came from.
type SourceType string

const (
	SourcePostgreSQL SourceType = "postgresql"
	SourceMySQL      SourceType = "mysql"
)

// Operation is the kind of change applied to a row or table.
type Operation string

const (
	OpInsert   Operation = "INSERT"
	OpUpdate   Operation = "UPDATE"
	OpDelete   Operation = "DELETE"
	OpTruncate Operation = "TRUNCATE"
)

// Position is an engine-neutral point in a source's change stream.
//
// Raw is the engine's own rendering, kept for operators and for handing back to
// the engine: a PostgreSQL LSN reads "0/3A2F110", a MySQL binlog coordinate
// reads "mysql-bin.000042:1234".
//
// Ordinal is a monotonically increasing value the engine derives from Raw. It
// is the only part downstream code may compare or use for identity, and it is
// meaningful only within one Lineage. PostgreSQL uses the LSN directly; MySQL
// composes the binlog file number and offset.
type Position struct {
	Raw     string `json:"raw"`
	Ordinal uint64 `json:"ordinal"`
}

// Before reports whether p precedes q. Callers must already know both positions
// share a Lineage; comparing across lineages is meaningless.
func (p Position) Before(q Position) bool { return p.Ordinal < q.Ordinal }

// Actor is who performed the transaction. Every field is optional and a nil
// field means "not observed" — never "observed as blank", and never the account
// the monitor itself connects with. The replication record carries none of
// this; it is supplied by enrichment when enrichment can supply it.
type Actor struct {
	Username    *string `json:"username"`
	ClientAddr  *string `json:"client_addr"`
	Application *string `json:"application"`
}

// Known reports whether any attribution was observed at all.
func (a Actor) Known() bool {
	return a.Username != nil || a.ClientAddr != nil || a.Application != nil
}

// Warning records something the capture layer could not represent faithfully.
// Warnings are evidence: they are how a finding can say what it did not see.
type Warning struct {
	Code   string `json:"code"`
	Detail string `json:"detail,omitempty"`
}

// Warning codes. Keep these stable; they appear in findings.
const (
	WarnUnchangedTOAST = "unchanged_toast"
	WarnUnsupportedTyp = "unsupported_type"
	WarnTruncatedValue = "truncated_value"

	// WarnSchemaDrift marks a change whose shape does not match the relation
	// definition the decoder holds. It is not an unsupported type and not a
	// truncated value: the table changed, and the copy being decoded against is
	// stale. A consumer filtering on the code needs to be told which of those it
	// is looking at.
	WarnSchemaDrift = "schema_drift"

	// WarnNonUTF8Value marks a value the source held as bytes that are not
	// valid UTF-8. Validation rejects invalid UTF-8 outright, so capture must
	// choose an explicit rendering (hex, for instance) and say so here.
	// Letting the encoder substitute U+FFFD instead would record a value the
	// database never held, silently.
	WarnNonUTF8Value = "non_utf8_value"
)

// Change is one row-level or table-level change inside a transaction.
//
// The three value maps distinguish three states deliberately:
//
//	key absent from the map  the value was not captured (see Warnings)
//	value is nil             the column is SQL NULL
//	value is non-nil         the column holds that text rendering
//
// Conflating "not captured" with NULL is how a detector ends up reasoning about
// data it never saw.
type Change struct {
	// BinaryColumns is transport metadata used before minimisation. Never stored.
	BinaryColumns map[string]bool    `json:"-"`
	Seq           int                `json:"seq"`
	Operation     Operation          `json:"operation"`
	Schema        string             `json:"schema"`
	Table         string             `json:"table"`
	RelationOID   uint32             `json:"relation_oid,omitempty"`
	Key           map[string]*string `json:"key,omitempty"`

	// KeyIsWholeRow says the "key" above is every column of the row, because
	// the relation is set to REPLICA IDENTITY FULL.
	//
	// It is not a composite key and must not be read as one. FULL is the
	// standard advice for a table with NO primary key, so PostgreSQL flags every
	// column as identity and a decoder that only counts key columns concludes
	// "composite" for a relation that has no key at all. Those are two different
	// facts with two different consequences, and features.go says outright that
	// the three key-shape states "must stay so".
	//
	// Reproduced live on a table with no primary key:
	//
	//	{"operation":"DELETE","key":{"kind":"k1","payload":"p1"},
	//	                      "old":{"kind":"k1","payload":"p1"}}
	//
	// Read from the protocol's replica-identity byte, never inferred from the
	// column count: a table whose primary key genuinely covers every column
	// looks identical from the outside and is not the same thing.
	KeyIsWholeRow bool               `json:"key_is_whole_row,omitempty"`
	Old           map[string]*string `json:"old,omitempty"`
	New           map[string]*string `json:"new,omitempty"`
	Warnings      []Warning          `json:"warnings,omitempty"`
}

// Envelope is one committed transaction, whole and ordered.
type Envelope struct {
	SchemaVersion string     `json:"schema_version"`
	SourceID      string     `json:"source_id"`
	SourceType    SourceType `json:"source_type"`

	// Lineage identifies the linear history a Position belongs to. It changes
	// when the source's history can revisit positions it already issued:
	// PostgreSQL supplies the timeline id, MySQL the server uuid. Identity
	// depends on it, which is why it is not optional.
	Lineage string `json:"lineage"`

	// TransactionRef is the engine's own transaction identifier — a PostgreSQL
	// xid, a MySQL GTID. It is EVIDENCE, not identity: PostgreSQL xids are
	// 32-bit and wrap, so the same value recurs over a long-lived source.
	// Attribution joins on it; deduplication must not.
	TransactionRef string `json:"transaction_ref,omitempty"`

	Begin      Position  `json:"begin"`
	Commit     Position  `json:"commit"`
	CommitTime Timestamp `json:"commit_time"`

	Changes []Change `json:"changes"`

	// CountsOnly is set, and Changes is empty, when the transaction was too
	// large to hold in memory. See CountsOnly.
	CountsOnly *CountsOnly `json:"counts_only,omitempty"`

	Warnings []Warning `json:"warnings,omitempty"`
	Actor    Actor     `json:"actor"`
}

// ReasonTooLarge is why a transaction is recorded as counts only. It is
// quoted on every check a counts-only transaction keeps from running, so a
// finding that is weaker than usual says why in the same words everywhere.
const ReasonTooLarge = "transaction too large to hold in memory"

// CountsOnly is a transaction recorded as how many rows it changed in each
// relation, rather than as the changes themselves.
//
// It exists because the alternative is worse for everyone. A transaction is
// held whole until COMMIT, and one large enough can take the process past
// its memory limit. The process is restarted, the stream redelivers the same
// transaction from the slot, and it dies again, while the slot retains
// write-ahead log on the customer's database for as long as that goes on.
// Past a byte budget the decoder stops keeping row identities and keeps these
// counts; the window is still judged on them, and every check that needed
// the identities says it was not applied and why.
//
// What survives is exactly what does not need a row's identity: how many
// rows were inserted, updated and deleted in each relation, and how many
// truncates. That is enough for the proportion of a table removed, which is
// the primary signal (invariant 8), and not enough for refill by identity,
// churn, key shape, or rows rewritten counted by identity.
type CountsOnly struct {
	// Reason is ReasonTooLarge.
	Reason string `json:"reason"`

	// Changes is how many changes the transaction carried in total, the sum
	// of every count in Relations.
	Changes int `json:"changes"`

	// ValueBytes is the bytes of column values the stream carried for the
	// transaction: every value of every tuple, before minimisation.
	ValueBytes int64 `json:"value_bytes"`

	// HeldBytes is the decoder's estimate of what holding the transaction
	// whole would have cost in memory, minimised, which is what a larger
	// task would have to accommodate.
	HeldBytes int64 `json:"held_bytes"`

	// BudgetBytes is the in-memory budget the transaction crossed.
	BudgetBytes int64 `json:"budget_bytes"`

	// MemoryLimitBytes is the memory limit the budget was derived from: the
	// task's or container's own limit when one was found, zero when none was.
	MemoryLimitBytes int64 `json:"memory_limit_bytes,omitempty"`

	// Relations is one entry per relation, sorted by schema, then table.
	Relations []RelationCount `json:"relations"`
}

// RelationCount is what one counts-only transaction did to one relation.
type RelationCount struct {
	Schema      string `json:"schema"`
	Table       string `json:"table"`
	RelationOID uint32 `json:"relation_oid,omitempty"`
	Inserted    int    `json:"inserted"`
	Updated     int    `json:"updated"`
	Deleted     int    `json:"deleted"`
	// Truncated counts TRUNCATE operations, not rows: a truncate carries no
	// row count, here as anywhere else.
	Truncated  int   `json:"truncated"`
	ValueBytes int64 `json:"value_bytes"`
}

// Relation is the "schema.table" every other stage keys a relation by.
func (r RelationCount) Relation() string { return r.Schema + "." + r.Table }

// Count reports how many changes of op this relation received.
func (r RelationCount) Count(op Operation) int {
	switch op {
	case OpInsert:
		return r.Inserted
	case OpUpdate:
		return r.Updated
	case OpDelete:
		return r.Deleted
	case OpTruncate:
		return r.Truncated
	}
	return 0
}

// Operations lists the four operations in a fixed order, for a caller that
// walks a RelationCount the way it would walk changes.
var Operations = [...]Operation{OpInsert, OpUpdate, OpDelete, OpTruncate}

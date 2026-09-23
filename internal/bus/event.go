// Package bus is the wire format Quell shares with the dbwatch platform.
//
// Quell consumes committed transactions from the platform's event bus rather
// than from a database, so that a MySQL connector and a PostgreSQL connector
// look identical to everything above `source`. That is the whole point of the
// boundary, and it is why this package exists rather than a second replication
// decoder per engine.
//
// # What this had to solve
//
// A `DBWatchEvent` is one row change. A Quell envelope is one committed
// transaction, and every feature it computes -- batching shape, modal share,
// refill-within-window -- is defined over a transaction. Loose rows are not
// evidence of anything. So the wire format has to carry two things the
// platform's event does not: which transaction a row belongs to, and whether
// all of that transaction arrived.
//
// The second is not paranoia. The bus loses events in two ways that leave no
// trace, both measured and recorded in docs/design/integration.md 12.6.2: a
// consumer restart strands up to a whole read batch permanently, and MAXLEN
// trims the oldest entries silently. Neither tells anybody.
//
// # Why a sequence and not a BEGIN marker
//
// The obvious design -- an explicit opening event, refuse a transaction that
// lacks one -- catches a transaction whose front was removed, which is what
// MAXLEN does. It does NOT catch one whose middle or tail went missing, and a
// stranded pending batch removes a contiguous run from wherever the consumer
// happened to die. A transaction can lose its end and still open.
//
// So every event carries its index within the transaction, and the last one
// says so. A transaction is accepted only if its indices run 0..n with no gap
// and the event at n is marked final. One integer and one boolean, checked in
// one place, and it catches loss at the front, the middle and the end alike.
//
// # Extending someone else's schema
//
// The added fields sit at the top level rather than inside a `quell` object,
// because they are things any producer should supply, not decoration Quell
// hangs off the side. A MySQL connector filling them correctly would produce
// evidence Quell can use without knowing MySQL exists.
//
// Verified against the platform's pydantic model: unknown fields are accepted
// and ignored, so an extended event is safe on a bus the platform's own engine
// reads. It parses ours, drops the additions, and carries on.
package bus

import (
	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// Event is one row change on the bus.
//
// The field names and JSON tags of the original fields match the platform's
// `DBWatchEvent` exactly, checked against its serialised output rather than
// against its source: `source_db_type` is "postgres" and not "postgresql",
// the actor's fields are `client_ip` and `application_name`, and the target's
// are `schema_name` and `table_name`. Those differ from Quell's own names and
// getting them wrong would be silent.
type Event struct {
	EventID      string `json:"event_id"`
	SourceDBID   string `json:"source_db_id"`
	SourceDBType string `json:"source_db_type"`
	TimestampUTC string `json:"timestamp_utc"`

	// TransactionID exists in the platform's model and is assigned by nothing
	// in it -- the declaration is the only occurrence of the name in its whole
	// source tree. Quell populates it.
	TransactionID string `json:"transaction_id"`
	SessionID     string `json:"session_id,omitempty"`

	Operation string      `json:"operation"`
	Actor     EventActor  `json:"actor"`
	Target    EventTarget `json:"target"`
	Change    EventChange `json:"change"`

	// QuellActor is the attribution Quell will believe, and the platform's
	// `actor` block above is not it.
	//
	// The platform's model cannot express "not observed": its username is a
	// plain string defaulting to "unknown", so a null there is not merely
	// unidiomatic, it is REJECTED -- 0 of 35,953 real events parsed until this
	// was split. Meanwhile its connector fills that field with the replication
	// connection's own configured username, which evidence.Actor forbids
	// outright: a field must never hold "the account the monitor itself
	// connects with".
	//
	// So the two travel separately. The platform's block stays a string it can
	// parse, and the three-state attribution rides here where nil still means
	// not observed. A producer that does not set this is read as having
	// observed nothing, which is the truthful default rather than a convenient
	// one.
	QuellActor *QuellActor `json:"quell_actor,omitempty"`

	RawOffset string `json:"raw_offset,omitempty"`

	// --- added for evidence; see the package comment ---

	// TxSeq is this event's index within its transaction, from zero, and TxLast
	// marks the final one. Together they are the only reason a consumer can
	// tell a complete transaction from the remains of one.
	TxSeq  int  `json:"tx_seq"`
	TxLast bool `json:"tx_last"`

	// BeginPosition and BeginOrdinal are where the transaction opened.
	//
	// Carried, though nothing in features, rules, boundary or enrich reads it,
	// because evidence.Validate does: it rejects a commit that precedes its own
	// begin. Dropping the field would not fail that check, it would make it
	// PASS VACUOUSLY for everything arriving over the bus -- a validator that
	// cannot fail is the shape of defect this package keeps finding elsewhere.
	BeginPosition string `json:"quell_begin_position,omitempty"`
	BeginOrdinal  uint64 `json:"quell_begin_ordinal,omitempty"`

	// CommitPosition and CommitOrdinal are the transaction's position in the
	// engine's log. The ordinal is what orders transactions and what appears in
	// the logical id; the raw form is what an operator recognises and what a
	// recovery point is quoted in. Both, because neither substitutes.
	CommitPosition string `json:"commit_position,omitempty"`
	CommitOrdinal  uint64 `json:"commit_ordinal,omitempty"`

	// CommitTime is when the transaction committed, which is not when the
	// event was received. The platform's `timestamp_utc` is receipt time and
	// the two differ; every Quell window is defined on commit time.
	CommitTime string `json:"commit_time,omitempty"`

	// SchemaVersion and Lineage identify the producer's evidence schema and the
	// stream. Lineage is not decoration: the logical id is
	// source:lineage:commit_ordinal, so a consumer that invents it would let a
	// re-created replication slot collide with the stream it replaced.
	SchemaVersion string `json:"quell_schema_version,omitempty"`
	Lineage       string `json:"quell_lineage,omitempty"`

	// TransactionRefSynthetic says the transaction id above was manufactured
	// because the producer had none.
	//
	// evidence.TransactionRef is the engine's own xid or GTID and attribution
	// joins on it, so handing back a commit ordinal wearing its name would be a
	// fabricated identifier that no validator can distinguish from a real one.
	// When this is set the far end leaves the field empty, which is true.
	TransactionRefSynthetic bool `json:"quell_tx_ref_synthetic,omitempty"`

	// RelationOID is the engine's own identifier for the relation, where the
	// engine has one. Carried so a transaction captured directly and the same
	// transaction arriving over the bus are the same bytes; a MySQL producer
	// simply omits it.
	RelationOID uint32 `json:"quell_relation_oid,omitempty"`

	// KeyIsWholeRow says the key above is every column of the row, because the
	// relation is REPLICA IDENTITY FULL. Carried because it is not a composite
	// key and a consumer that read it as one would withhold key shape for the
	// wrong reason (#106) -- and because a MySQL producer has the same
	// distinction to make.
	KeyIsWholeRow bool `json:"quell_key_is_whole_row,omitempty"`

	// Key is the row's identity. Required for UPDATE and DELETE by the evidence
	// contract, and the platform's event has nowhere to put it -- its `before`
	// for a DELETE happens to hold the key columns under REPLICA IDENTITY
	// DEFAULT, but that is a coincidence of one setting and not a contract.
	Key map[string]*string `json:"quell_key,omitempty"`

	// Warnings travel with the change they qualify. An `unchanged_toast` says a
	// value is a placeholder rather than the real one; dropping it in transit
	// would leave the far end treating a placeholder as data.
	Warnings []evidence.Warning `json:"quell_warnings,omitempty"`

	// TxWarnings are the transaction's own, carried on its final event so they
	// arrive exactly once.
	TxWarnings []evidence.Warning `json:"quell_tx_warnings,omitempty"`
}

// EventActor mirrors the platform's Actor.
//
// Its `username` is not what it appears to be. The platform's PostgreSQL
// connector sets it to the replication connection's own configured username --
// the same constant on every event it will ever emit -- and never assigns the
// other two. Quell carries the field for compatibility and does not treat it as
// identity. See docs/design/integration.md 12.5.
type EventActor struct {
	// Username is a plain string, NOT a pointer, because the platform's model
	// declares it `str` with a default of "unknown" and rejects null. Quell
	// writes that same sentinel when it has observed nothing, which is the
	// platform's own spelling of "not observed".
	Username        string  `json:"username"`
	ClientIP        *string `json:"client_ip"`
	ApplicationName *string `json:"application_name"`
}

// unobserved is the platform's sentinel for an actor it does not know. It is
// the default its own model supplies, so writing it is compatibility rather
// than invention -- but it is a sentinel, and Quell never reads it back as
// attribution.
const unobserved = "unknown"

// QuellActor carries attribution with the three states intact: absent, nil
// meaning observed-to-be-nothing, or a value.
type QuellActor struct {
	Username    *string `json:"username,omitempty"`
	ClientAddr  *string `json:"client_addr,omitempty"`
	Application *string `json:"application,omitempty"`
}

// EventTarget mirrors the platform's Target.
type EventTarget struct {
	Database    *string  `json:"database"`
	SchemaName  string   `json:"schema_name"`
	TableName   string   `json:"table_name"`
	ColumnNames []string `json:"column_names,omitempty"`
}

// EventChange mirrors the platform's Change.
//
// Before and After are JSON objects, which is what makes this format able to
// carry Quell's evidence at all: an absent key and a present null are different
// on the wire, so the three-state contract survives. The platform's text
// decoder destroys that distinction before the event is built, but the event
// itself was never the problem.
type EventChange struct {
	RowCount int                `json:"row_count"`
	Before   map[string]*string `json:"before"`
	After    map[string]*string `json:"after"`
}

package pgoutput

import (
	"fmt"
	"unicode/utf8"

	"github.com/kelimira/quell/internal/evidence"
)

// Stream turns decoded protocol messages into transaction envelopes.
//
// It exists because the protocol is stateful in a way the envelope contract is
// not. Insert, Update, Delete and Truncate carry a relation OID and nothing
// else: a decoder that does not retain the Relation messages that preceded them
// cannot name a table at all, and one that retains them carelessly will name the
// wrong one after a schema change. Everything awkward in this file follows from
// that single fact.
type Stream struct {
	sourceID string
	lineage  string

	// relations is the cache. PostgreSQL sends a Relation message before the
	// first change to a table in a session, and again whenever its definition
	// changes, so entries are replaced rather than merged — a column dropped
	// from a table must not survive in our copy of it.
	relations map[uint32]Relation

	// open is the transaction being assembled, nil between COMMIT and BEGIN.
	open *evidence.Envelope
}

// NewStream returns a Stream stamping evidence with the given source identity.
func NewStream(sourceID, lineage string) *Stream {
	return &Stream{
		sourceID:  sourceID,
		lineage:   lineage,
		relations: map[uint32]Relation{},
	}
}

// Relations returns how many relation definitions are cached, so a caller can
// tell a stream that has learned its schema from one that has not.
func (s *Stream) Relations() int { return len(s.relations) }

// Apply feeds one decoded message to the stream.
//
// It returns a completed envelope on COMMIT and nil otherwise. An error means
// the stream said something this code cannot represent faithfully, and the
// caller must stop rather than continue: a decoder that skips what it cannot
// understand produces a record that is silently short, which is
// indistinguishable downstream from a quiet database.
func (s *Stream) Apply(msg any) (*evidence.Envelope, error) {
	switch m := msg.(type) {
	case Relation:
		s.relations[m.OID] = m
		return nil, nil

	case Begin:
		if s.open != nil {
			// Transactions do not nest in this protocol. Silently starting a new
			// one would discard every change already collected.
			return nil, fmt.Errorf("BEGIN for xid %d arrived while xid %s was still open",
				m.XID, s.open.TransactionRef)
		}
		s.open = &evidence.Envelope{
			SchemaVersion:  evidence.SchemaVersion,
			SourceID:       s.sourceID,
			SourceType:     evidence.SourcePostgreSQL,
			Lineage:        s.lineage,
			TransactionRef: fmt.Sprintf("%d", m.XID),
			Begin:          position(m.FinalLSN),
		}
		return nil, nil

	case Commit:
		if s.open == nil {
			return nil, fmt.Errorf("COMMIT at %s arrived with no open transaction", lsn(m.CommitLSN))
		}
		env := s.open
		s.open = nil
		env.Commit = position(m.CommitLSN)

		// Commit time is set HERE and only here. BEGIN carries a timestamp too,
		// and in this protocol it is the same value — logical decoding replays a
		// transaction at commit, so the begin message already knows when it
		// committed. Setting it in both places made the assignment that matters
		// removable without any test noticing, because the redundant one covered
		// for it. One source, and ordering is defined by commit.
		env.CommitTime = evidence.NewTimestamp(m.CommitTime)
		return env, nil

	case Insert:
		return nil, s.change(m.RelationOID, evidence.OpInsert, nil, &m.New)
	case Update:
		return nil, s.change(m.RelationOID, evidence.OpUpdate, m.Old, &m.New)
	case Delete:
		return nil, s.change(m.RelationOID, evidence.OpDelete, &m.Old, nil)

	case Typ, Origin, Msg:
		// Carried by the protocol, carrying no row change. They must not stop
		// the stream: a Type message precedes the Relation message for every
		// column of a user-defined type, so refusing one would halt the decode
		// path on any schema containing an enum, a domain, or a citext column.
		return nil, nil

	case Truncate:
		// One protocol message, one change per relation. A truncate of four
		// tables is four destructive events, not one — collapsing them would
		// make the count of what was destroyed depend on how the statement was
		// written.
		for _, oid := range m.RelationOIDs {
			if err := s.change(oid, evidence.OpTruncate, nil, nil); err != nil {
				return nil, err
			}
		}
		return nil, nil
	}

	return nil, fmt.Errorf("stream cannot apply message of type %T", msg)
}

// change appends one row- or table-level change to the open transaction.
func (s *Stream) change(oid uint32, op evidence.Operation, old, new *Tuple) error {
	if s.open == nil {
		return fmt.Errorf("%s for relation %d arrived with no open transaction", op, oid)
	}

	rel, ok := s.relations[oid]
	if !ok {
		// The protocol guarantees a Relation message before the first change to
		// a table. Not having one means the stream was joined mid-transaction,
		// or messages were dropped. Either way the change cannot be named, and
		// an unnamed change is not evidence — it is a gap, and gaps are reported
		// rather than guessed at.
		return fmt.Errorf("change to relation %d arrived before its definition; "+
			"the stream was joined after the relation message or evidence was lost", oid)
	}

	c := evidence.Change{
		Seq:         len(s.open.Changes),
		Operation:   op,
		Schema:      rel.Namespace,
		Table:       rel.Name,
		RelationOID: oid,
	}

	if old != nil {
		values, warnings := columns(rel, *old)
		c.Warnings = append(c.Warnings, warnings...)

		// The key is the FLAGGED columns, in both tuple shapes.
		//
		// A key tuple is not "the key and nothing else": it has one slot per
		// column of the relation, with the non-key ones sent as NULL. Taking the
		// whole tuple as the key reported a three-column key on a table keyed on
		// one, which then reads as a composite key everywhere downstream — the
		// exact confusion this protocol was adopted to remove.
		c.Key = keyOf(rel, values)

		// Only a full old row is old-row evidence. A key tuple's NULLs are
		// placeholders for columns that were not transmitted, not values the row
		// held, and recording them as Old would assert the row was mostly empty.
		if old.Kind == TupleOld {
			c.Old = values
		}
	}
	if new != nil {
		values, warnings := columns(rel, *new)
		c.Warnings = append(c.Warnings, warnings...)
		c.New = values
		if c.Key == nil {
			c.Key = keyOf(rel, values)
		}
	}

	s.open.Changes = append(s.open.Changes, c)
	return nil
}

// columns renders a tuple against its relation definition.
//
// The three states the envelope contract distinguishes are preserved exactly:
// a column absent from the map was not captured, a nil value is SQL NULL, and a
// non-nil value is the text the database sent. An unchanged TOAST value is the
// first case and carries a warning, because it is a column whose value we do not
// know — reporting it as NULL would claim the database holds no value there.
func columns(rel Relation, t Tuple) (map[string]*string, []evidence.Warning) {
	if len(t.Values) == 0 {
		return nil, nil
	}
	out := make(map[string]*string, len(t.Values))
	var warnings []evidence.Warning

	for i, v := range t.Values {
		name := fmt.Sprintf("column_%d", i)
		if i < len(rel.Columns) {
			name = rel.Columns[i].Name
		} else {
			// More values than the cached definition has columns: the relation
			// changed and we are working from a stale copy. Naming the column by
			// position is honest about what is known.
			warnings = append(warnings, evidence.Warning{
				Code:   evidence.WarnSchemaDrift,
				Detail: fmt.Sprintf("%s.%s sent %d columns, the cached definition has %d", rel.Namespace, rel.Name, len(t.Values), len(rel.Columns)),
			})
		}

		switch {
		case v.Unchanged:
			// Absent from the map, deliberately.
			warnings = append(warnings, evidence.Warning{
				Code:   evidence.WarnUnchangedTOAST,
				Detail: name + " was not transmitted because it did not change",
			})
		case v.Null:
			out[name] = nil
		case !utf8.ValidString(v.Text):
			// Validation rejects invalid UTF-8, and letting the encoder
			// substitute U+FFFD would record a value the database never held.
			hexed := fmt.Sprintf("\\x%x", v.Text)
			out[name] = &hexed
			warnings = append(warnings, evidence.Warning{
				Code:   evidence.WarnNonUTF8Value,
				Detail: name + " is not valid UTF-8 and is rendered as hex",
			})
		default:
			text := v.Text
			out[name] = &text
		}
	}
	return out, warnings
}

// keyOf extracts the replica-identity columns from a full row.
//
// This reads the key flags the Relation message carries. It is the whole reason
// the production path uses this protocol rather than the text plugin, which
// marks no column as the key and left the identity to be inferred from a column
// being named "id".
func keyOf(rel Relation, values map[string]*string) map[string]*string {
	var out map[string]*string
	for _, c := range rel.Columns {
		if !c.Key {
			continue
		}
		v, ok := values[c.Name]
		if !ok {
			// A key column that was not captured means the key is incomplete,
			// and a partial key identifies the wrong row. Better none.
			return nil
		}
		if out == nil {
			out = map[string]*string{}
		}
		out[c.Name] = v
	}
	return out
}

func lsn(v uint64) string { return fmt.Sprintf("%X/%X", uint32(v>>32), uint32(v)) }

func position(v uint64) evidence.Position {
	return evidence.Position{Raw: lsn(v), Ordinal: v}
}

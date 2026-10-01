package pgoutput

import (
	"fmt"
	"unicode/utf8"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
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

	// transform, when set, is applied to every change as it is decoded,
	// before it joins the open transaction. See SetChangeTransform.
	transform func(evidence.Change) evidence.Change

	// budget bounds the open transaction; see SetBudget. held is the
	// estimated size of what the open transaction holds, counting says it
	// has crossed the budget and holds nothing, and tally counts it either
	// way. All three are touched only when a budget is set.
	budget   Budget
	held     int64
	counting bool
	tally    tally
}

// SetBudget bounds how much of one open transaction the stream holds. Past
// b.Bytes, estimated, it drops the changes it holds and counts the rest, and
// the transaction is emitted as evidence.CountsOnly. A zero budget, the
// default, holds every transaction whole however large.
//
// Whether a transaction crosses the budget depends only on the transaction
// and the budget, so the same stream under the same budget always yields the
// same record, which is what lets a redelivered transaction be recognised.
//
// Set it before the first message is applied.
func (s *Stream) SetBudget(b Budget) { s.budget = b }

// SetChangeTransform makes the stream apply f to every change as it is
// decoded, so that what the open transaction holds is f's result and never
// the change as it arrived. The agent's minimiser is the one f: a
// transaction is held whole until COMMIT, and holding it minimised rather
// than with every column of every row is most of what a large one costs.
//
// Set it before the first message is applied.
func (s *Stream) SetChangeTransform(f func(evidence.Change) evidence.Change) { s.transform = f }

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
		s.held, s.counting = 0, false
		s.tally.reset()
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
		if s.counting {
			env.Changes = nil
			env.CountsOnly = s.tally.countsOnly(s.budget)
		}
		s.held, s.counting = 0, false
		s.tally.reset()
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
		// All or nothing. Appending as it went meant a truncate of four tables
		// that failed on the third left two changes in the open transaction, and
		// a later COMMIT shipped that envelope as complete: four tables emptied,
		// two recorded, Seq contiguous, passing the contract. That is the
		// "silently short record" this package exists to prevent, and it defeats
		// the reason a truncate expands 1:N in the first place — the count of
		// what was destroyed must not depend on how the statement was written.
		if len(m.RelationOIDs) == 0 {
			return nil, fmt.Errorf("TRUNCATE names no relations; a truncate of nothing is not a message this stream can record")
		}
		// Checked HERE because the staging loop below reads len(s.open.Changes)
		// at the call site, BEFORE describe gets to perform its own nil check.
		// Insert, Update and Delete all reach that check and return cleanly; this
		// one path dereferenced nil first and panicked -- in the package whose
		// stated contract is that it refuses anything it cannot fully consume.
		// For exactly one message kind, the refusal path was a segfault.
		if s.open == nil {
			return nil, fmt.Errorf("%s for %d relation(s) arrived with no open transaction",
				evidence.OpTruncate, len(m.RelationOIDs))
		}
		staged := make([]evidence.Change, 0, len(m.RelationOIDs))
		for _, oid := range m.RelationOIDs {
			c, err := s.describe(oid, evidence.OpTruncate, nil, nil, len(s.open.Changes)+len(staged))
			if err != nil {
				return nil, err
			}
			if s.transform != nil {
				c = s.transform(c)
			}
			staged = append(staged, c)
		}
		for _, c := range staged {
			s.hold(c, 0)
		}
		return nil, nil
	}

	return nil, fmt.Errorf("stream cannot apply message of type %T", msg)
}

// change appends one row- or table-level change to the open transaction.
// InTransaction reports whether a transaction has begun and not yet committed,
// so that its changes so far are held here and nowhere durable.
func (s *Stream) InTransaction() bool { return s.open != nil }

func (s *Stream) change(oid uint32, op evidence.Operation, old, new *Tuple) error {
	if s.open == nil {
		return fmt.Errorf("%s for relation %d arrived with no open transaction", op, oid)
	}
	c, err := s.describe(oid, op, old, new, len(s.open.Changes))
	if err != nil {
		return err
	}
	if s.transform != nil {
		c = s.transform(c)
	}
	var values int64
	if s.budget.Bytes > 0 {
		values = valueBytes(old) + valueBytes(new)
	}
	s.hold(c, values)
	return nil
}

// hold adds one decoded change to the open transaction, or only to its
// counts once the transaction has crossed the budget.
//
// The change that would cross the budget is the one that switches: every
// change held so far is let go at once, and from then on each change is
// described, counted and dropped. Described rather than skipped, because the
// description is what refuses a change the stream cannot name, and a counted
// transaction must be refused for exactly what a held one would be.
func (s *Stream) hold(c evidence.Change, values int64) {
	if s.budget.Bytes <= 0 {
		s.open.Changes = append(s.open.Changes, c)
		return
	}
	cost := heldBytes(c)
	s.tally.held += cost
	s.tally.add(c, values)
	if s.counting {
		return
	}
	if s.held+cost > s.budget.Bytes {
		s.counting = true
		s.open.Changes = nil
		s.held = 0
		return
	}
	s.held += cost
	s.open.Changes = append(s.open.Changes, c)
}

// Counting reports whether the open transaction has crossed its budget and
// is being counted rather than held.
func (s *Stream) Counting() bool { return s.counting }

// describe builds one change without recording it, so a caller producing several
// from one message can stage them and append only if every one succeeds.
func (s *Stream) describe(oid uint32, op evidence.Operation, old, new *Tuple, seq int) (evidence.Change, error) {
	if s.open == nil {
		return evidence.Change{}, fmt.Errorf("%s for relation %d arrived with no open transaction", op, oid)
	}

	rel, ok := s.relations[oid]
	if !ok {
		// The protocol guarantees a Relation message before the first change to
		// a table. Not having one means the stream was joined mid-transaction,
		// or messages were dropped. Either way the change cannot be named, and
		// an unnamed change is not evidence — it is a gap, and gaps are reported
		// rather than guessed at.
		return evidence.Change{}, fmt.Errorf("change to relation %d arrived before its definition; "+
			"the stream was joined after the relation message or evidence was lost", oid)
	}

	c := evidence.Change{
		Seq:         seq,
		Operation:   op,
		Schema:      rel.Namespace,
		Table:       rel.Name,
		RelationOID: oid,
		// Read from the protocol's own byte rather than counted from the
		// columns. With REPLICA IDENTITY FULL every column is flagged as
		// identity, so counting them concludes "composite key" for a relation
		// that has NO key -- which is why FULL is the standard advice for such
		// a table in the first place. A table whose primary key genuinely
		// covers every column looks identical from the outside and is a
		// different fact.
		KeyIsWholeRow: rel.ReplicaIdentity == replicaIdentityFull,
	}
	c.BinaryColumns = map[string]bool{}
	for _, col := range rel.Columns {
		if col.TypeOID == 17 {
			c.BinaryColumns[col.Name] = true
		}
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
			// The key is being taken from the NEW tuple because the old one gave
			// none. On a key-changing UPDATE that is the row the change moved
			// TO, not the row that changed, so it is recorded rather than
			// silently substituted.
			c.Key = keyOf(rel, values)
			if old != nil && len(c.Key) > 0 {
				c.Warnings = append(c.Warnings, evidence.Warning{
					Code:   evidence.WarnSchemaDrift,
					Detail: "the identifying tuple yielded no key, so this change is identified by its new key; on a key-changing update that names the row it became",
				})
			}
		}
	}

	return c, nil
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

	// Drift is reported in BOTH directions, once.
	//
	// Only the wide case warned. A tuple NARROWER than the cached definition is
	// the same fact — we are working from a stale copy — and it was accepted
	// silently, with the values landing on whichever columns happened to sit at
	// those indices. Constructed: a table cached as (id, email, name) whose live
	// form is (email, name) produced key {id: "alice@example.com"} with zero
	// warnings, passing the evidence contract. The surviving values are
	// attributed to columns that did not send them, and the key-extent estimator
	// reads that key.
	if len(t.Values) != len(rel.Columns) {
		warnings = append(warnings, evidence.Warning{
			Code: evidence.WarnSchemaDrift,
			Detail: fmt.Sprintf("%s.%s sent %d column(s), the cached definition has %d; "+
				"values are named by position and may be attributed to the wrong columns",
				rel.Namespace, rel.Name, len(t.Values), len(rel.Columns)),
		})
	}

	for i, v := range t.Values {
		var name string
		if i < len(rel.Columns) {
			name = rel.Columns[i].Name
		} else {
			// A positional fallback must not be able to collide with a real
			// column name. "column_2" is a legal PostgreSQL identifier, and a
			// relation carrying one had its transmitted value destroyed and
			// replaced by a different column's. The bracket is not legal in an
			// unquoted identifier, so this name cannot be a column's.
			name = fmt.Sprintf("[unnamed column %d]", i)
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
		if v == nil && rel.ReplicaIdentity != replicaIdentityFull {
			// A key column that arrived as SQL NULL identifies nothing: WHERE id
			// IS NULL is exactly as useless as no key at all. It was accepted,
			// and because len(Key) was then 1 the contract's rule -- "a deletion
			// that cannot name its row is not evidence" -- passed. For
			// IDENTIFICATION, "is NULL" and "not captured" are the same fact,
			// and only the second was disqualifying.
			//
			// UNDER FULL IDENTITY THAT REASONING INVERTS, and refusing there was
			// a defect. With FULL the identity is the whole row, so a null is an
			// ordinary part of it rather than a missing key: `WHERE kind = 'k1'
			// AND payload IS NULL` names the row perfectly well, and a table
			// keyed on nothing is exactly where nullable columns live. Under
			// DEFAULT or an index a null cannot occur -- a primary key and a
			// replica-identity index are both NOT NULL -- so a null there really
			// does mean something is wrong.
			//
			// Measured before the fix: a DELETE on a FULL relation with one null
			// column produced an empty key, Validate rejected it as "a deletion
			// that cannot name its row", and internal/pipeline returns that as a
			// terminal error. One null on a keyless table stopped monitoring, on
			// a row that was entirely identifiable.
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

// replicaIdentityFull is PostgreSQL's 'f': every column forms the identity.
// The others are 'd' (default, the primary key), 'n' (nothing) and 'i' (a
// nominated unique index).
const replicaIdentityFull = 'f'

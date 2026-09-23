package bus

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// ErrIncomplete is returned for a transaction that did not arrive whole.
//
// It is deliberately not a warning. A transaction missing rows is not a smaller
// transaction -- every share, every rate and every modal count computed from it
// would be a measurement of what survived, and would look entirely reasonable.
// The pipeline is expected to refuse it and say so.
var ErrIncomplete = errors.New("incomplete transaction")

// Reassembler turns events back into committed transactions.
//
// It holds one partial transaction per id and emits when the final event
// arrives. Transactions may interleave on the bus -- nothing promises they
// won't -- so keying by id rather than assuming contiguity costs one map and
// removes an assumption.
type Reassembler struct {
	open map[string]*partial

	// done remembers transactions already emitted, so a redelivery arriving
	// after one completed does not resurrect it as a phantom partial. Without
	// this, a duplicate of the final event alone re-creates an entry that can
	// never close, and Pending() -- which is the signal that evidence was lost
	// -- fills with transactions that were never lost at all.
	//
	// Bounded, and in insertion order, because an unbounded set here would be
	// the memory leak of issue #107 in a new place. Past the bound, a very late
	// redelivery is re-emitted rather than suppressed: the ledger is idempotent
	// so a duplicate transaction costs nothing, while unbounded growth on a
	// stream that never ends costs the process.
	done     map[string]int
	doneRing []string

	// openOrder is the order partial transactions were first seen, so the
	// oldest can be dropped when too many accumulate.
	openOrder []string

	// abandoned counts partials dropped for want of room. A count that only
	// ever rises would say nothing about whether loss is happening NOW, so the
	// two are separate: Pending() is what is held, Abandoned() is what was
	// given up on.
	abandoned int
}

// doneBound is how many completed transaction ids are remembered. Redelivery
// happens close behind delivery or not at all -- the bus has no mechanism that
// replays an old entry -- so this only has to cover the near past.
const doneBound = 4096

// openBound is how many partial transactions may be held at once.
//
// Unbounded was the original, and it is the same leak as issue #107 wearing a
// different name: every consumer restart strands up to a whole read batch
// (12.6.2), so partials accumulate for the life of the process, each holding
// its rows. Past this bound the oldest is abandoned and counted.
const openBound = 4096

type partial struct {
	events []Event
	seen   map[int]bool
	last   int // index of the event marked final, or -1
}

// NewReassembler returns a Reassembler ready to use.
func NewReassembler() *Reassembler {
	return &Reassembler{open: map[string]*partial{}, done: map[string]int{}}
}

func (r *Reassembler) closeOpen(id string) {
	delete(r.open, id)
	for i, held := range r.openOrder {
		if held == id {
			r.openOrder = append(r.openOrder[:i], r.openOrder[i+1:]...)
			return
		}
	}
}

func (r *Reassembler) evictOldestIfOverBound() {
	for len(r.open) > openBound && len(r.openOrder) > 0 {
		oldest := r.openOrder[0]
		r.openOrder = r.openOrder[1:]
		if _, held := r.open[oldest]; held {
			delete(r.open, oldest)
			r.abandoned++
		}
	}
}

// Abandoned reports partial transactions dropped because too many were held at
// once. Non-zero means evidence was lost here rather than upstream.
func (r *Reassembler) Abandoned() int { return r.abandoned }

func (r *Reassembler) markDone(id string, final int) {
	if _, ok := r.done[id]; ok {
		return
	}
	r.done[id] = final
	r.doneRing = append(r.doneRing, id)
	if len(r.doneRing) > doneBound {
		delete(r.done, r.doneRing[0])
		r.doneRing = r.doneRing[1:]
	}
}

// Add takes one event. It returns a complete envelope when the event closes a
// transaction, and (nil, nil) while a transaction is still arriving.
//
// A transaction is complete when its indices run 0..n with no gap and the event
// at n is marked final. That single rule is what distinguishes a transaction
// from the remains of one, and it holds for loss at the front, in the middle,
// and at the end -- see the package comment for why an opening marker alone
// would not.
func (r *Reassembler) Add(ev Event) (*evidence.Envelope, error) {
	if ev.TransactionID == "" {
		return nil, fmt.Errorf("%w: event %q names no transaction", ErrIncomplete, ev.EventID)
	}
	if ev.TxSeq < 0 {
		return nil, fmt.Errorf("%w: event %q has a negative index %d", ErrIncomplete, ev.EventID, ev.TxSeq)
	}

	id := identity(ev)

	if final, ok := r.done[id]; ok {
		// A late event claiming an index past the one that closed this
		// transaction means the transaction was emitted short. Silence here
		// would be the package's own promise inverted: an incomplete
		// transaction accepted, with the missing rows arriving afterwards to
		// nobody.
		if ev.TxSeq > final {
			return nil, fmt.Errorf("%w: transaction %q was completed at index %d, "+
				"and index %d arrived afterwards", ErrIncomplete, ev.TransactionID, final, ev.TxSeq)
		}
		return nil, nil
	}

	p := r.open[id]
	if p == nil {
		p = &partial{seen: map[int]bool{}, last: -1}
		r.open[id] = p
		r.openOrder = append(r.openOrder, id)
		r.evictOldestIfOverBound()
	}

	// A redelivery is not an error: the bus is at-least-once for anything it
	// does deliver, and the same event arriving twice must not turn one
	// transaction into two.
	if p.seen[ev.TxSeq] {
		return nil, nil
	}
	p.seen[ev.TxSeq] = true
	p.events = append(p.events, ev)
	if ev.TxLast {
		p.last = ev.TxSeq
	}

	if p.last < 0 || len(p.seen) != p.last+1 {
		return nil, nil
	}

	env, err := assemble(p.events, p.last+1)
	if err != nil {
		// Left open deliberately. Marking it done before knowing it assembles
		// would suppress every later event for it, so a transaction that
		// failed once could never be retried and its remaining evidence would
		// be dropped in silence.
		return nil, err
	}
	r.closeOpen(id)
	r.markDone(id, p.last)
	return env, nil
}

// identity is what distinguishes one transaction from another.
//
// NOT the transaction id. evidence.Envelope says outright that TransactionRef
// "is evidence, not identity: PostgreSQL xids are 32-bit and wrap", and the
// evidence model already names what identity is -- the logical id is
// source:lineage:commit_ordinal. This keys on exactly that.
//
// Both halves of the lesson were measured against this project's own corpus,
// one consumer reading one bus rather than a fresh reassembler per transaction:
//
//	keyed on the id alone      300 of 1561 transactions,  2810 of 35953 rows
//	keyed on source+lineage+id 1540 of 1561 transactions, 35070 of 35953 rows
//	keyed on the logical id    1561 of 1561, 35953 of 35953
//
// In the first two cases no error was raised and Pending() read zero. The
// middle one is the trap: adding the source and the lineage looks like the
// fix, and still silently destroys 21 transactions, because a stream reuses an
// xid after wraparound -- which is the thing the evidence model warned about.
func identity(ev Event) string {
	return ev.SourceDBID + "\x00" + ev.Lineage + "\x00" + strconv.FormatUint(ev.CommitOrdinal, 10)
}

// Pending reports transactions that have been partly received and never closed.
//
// This is the visible form of the loss the bus does not report. A consumer that
// simply stopped hearing about a transaction has no way to distinguish "still
// arriving" from "the rest was trimmed away", so the count is surfaced rather
// than silently held -- the same reason internal/retention watches the slot.
func (r *Reassembler) Pending() int { return len(r.open) }

// PendingIDs returns the identifiers of the unclosed transactions, so a caller
// can say which rather than only how many.
func (r *Reassembler) PendingIDs() []string {
	ids := make([]string, 0, len(r.open))
	for id := range r.open {
		ids = append(ids, id)
	}
	return ids
}

func assemble(events []Event, n int) (*evidence.Envelope, error) {
	ordered := make([]Event, n)
	for _, ev := range events {
		if ev.TxSeq >= n {
			return nil, fmt.Errorf("%w: transaction %q has index %d beyond its final %d",
				ErrIncomplete, ev.TransactionID, ev.TxSeq, n-1)
		}
		ordered[ev.TxSeq] = ev
	}

	first := ordered[0]
	last := ordered[n-1]

	// The envelope's header is taken from ONE event and applied to all of them,
	// so the events have to agree about what they describe.
	//
	// Source, lineage and commit position are NOT checked here, and their
	// absence is deliberate rather than an oversight: they are the identity the
	// reassembler groups by, so within one partial they are equal by
	// construction. A check that cannot fail is worse than no check -- it reads
	// like a guarantee.
	//
	// These two can differ, because neither is part of the key.
	for _, ev := range ordered[1:] {
		switch {
		case ev.TransactionID != first.TransactionID:
			return nil, fmt.Errorf("%w: commit position %d carries two transaction ids, %q and %q",
				ErrIncomplete, first.CommitOrdinal, first.TransactionID, ev.TransactionID)
		case ev.CommitTime != first.CommitTime:
			return nil, fmt.Errorf("%w: transaction %q mixes commit times %q and %q",
				ErrIncomplete, first.TransactionID, first.CommitTime, ev.CommitTime)
		}
	}

	ts, err := evidence.NewTimestampFromLayout(first.CommitTime)
	if err != nil {
		return nil, fmt.Errorf("transaction %q: commit time: %w", first.TransactionID, err)
	}

	changes := make([]evidence.Change, n)
	for i, ev := range ordered {
		changes[i] = evidence.Change{
			Seq:           i,
			Operation:     evidence.Operation(ev.Operation),
			Schema:        ev.Target.SchemaName,
			Table:         ev.Target.TableName,
			RelationOID:   ev.RelationOID,
			Key:           ev.Key,
			KeyIsWholeRow: ev.KeyIsWholeRow,
			Old:           ev.Change.Before,
			New:           ev.Change.After,
			Warnings:      ev.Warnings,
		}
	}

	// An id the producer manufactured is not an xid, and TransactionRef is
	// where attribution joins on real ones.
	ref := first.TransactionID
	if first.TransactionRefSynthetic {
		ref = ""
	}

	env := &evidence.Envelope{
		SchemaVersion:  first.SchemaVersion,
		SourceID:       first.SourceDBID,
		SourceType:     sourceType(first.SourceDBType),
		Lineage:        first.Lineage,
		TransactionRef: ref,
		Begin: evidence.Position{
			Raw:     first.BeginPosition,
			Ordinal: first.BeginOrdinal,
		},
		Commit: evidence.Position{
			Raw:     first.CommitPosition,
			Ordinal: first.CommitOrdinal,
		},
		CommitTime: ts,
		Changes:    changes,
		Warnings:   last.TxWarnings,
		// Attribution comes from the Quell block or from nowhere. The
		// platform's own actor field holds the replication connection's
		// configured username -- the one thing evidence.Actor says the field
		// must never hold -- so reading it would fabricate attribution that no
		// validator could catch. Fabrication is worse than loss.
		Actor: quellActorToEvidence(first.QuellActor),
	}
	return env, nil
}

func quellActorToEvidence(a *QuellActor) evidence.Actor {
	if a == nil {
		return evidence.Actor{}
	}
	return evidence.Actor{Username: a.Username, ClientAddr: a.ClientAddr, Application: a.Application}
}

package ledger

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// Memory is an in-memory Ledger. It serves M1 and M2, which need no database,
// and it is the reference implementation the conformance suite was written
// against.
//
// Evidence is stored in its canonical serialized form rather than as a struct.
// That costs a little CPU and buys two properties outright: a caller cannot
// mutate stored evidence by holding on to the maps it passed in, and anything
// retrieved re-marshals to exactly the bytes that were accepted.
type Memory struct {
	mu      sync.RWMutex
	byID    map[string][]byte
	streams map[streamKey]*stream
}

type streamKey struct {
	sourceID string
	lineage  string
}

// stream is one lineage's accepted evidence, kept in commit order.
type stream struct {
	entries  []entry // sorted by ordinal
	accepted evidence.Position
	hasAny   bool
}

type entry struct {
	ordinal   uint64
	logicalID string
	at        int64 // commit time, unix nanoseconds; see Meta
}

var _ Ledger = (*Memory)(nil)

func NewMemory() *Memory {
	return &Memory{
		byID:    make(map[string][]byte),
		streams: make(map[streamKey]*stream),
	}
}

func (m *Memory) Accept(ctx context.Context, e evidence.Envelope) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}

	// Validate and serialize before taking the lock. A rejected envelope must
	// leave nothing behind, and the cheapest way to guarantee that is to do
	// everything fallible before anything is mutated.
	if err := e.Validate(); err != nil {
		return false, fmt.Errorf("%w: %w", ErrInvalidEvidence, err)
	}
	canonical, err := evidence.Marshal(e)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrInvalidEvidence, err)
	}

	id := e.LogicalID()
	key := streamKey{sourceID: e.SourceID, lineage: e.Lineage}

	m.mu.Lock()
	defer m.mu.Unlock()

	// Redelivery is expected and is not an error. The caller learns it was a
	// duplicate from the returned bool, not from an error it has to classify.
	//
	// Conflicting evidence under the same identity is a different matter, and
	// comparing the canonical bytes is what tells them apart. Silently treating
	// a conflict as redelivery is how an identity collision hides: the second
	// transaction disappears and the ledger reports a healthy duplicate.
	if stored, exists := m.byID[id]; exists {
		if same, decided := atAnotherResolution(stored, e); decided {
			if !same {
				return false, fmt.Errorf("%w: %s", ErrConflictingEvidence, id)
			}
			return false, nil
		}
		if !bytes.Equal(stored, canonical) {
			return false, fmt.Errorf("%w: %s", ErrConflictingEvidence, id)
		}
		return false, nil
	}

	m.byID[id] = canonical

	s := m.streams[key]
	if s == nil {
		s = &stream{}
		m.streams[key] = s
	}
	s.insert(entry{ordinal: e.Commit.Ordinal, logicalID: id, at: e.CommitTime.Time().UnixNano()})

	if !s.hasAny || s.accepted.Ordinal < e.Commit.Ordinal {
		s.accepted = e.Commit
		s.hasAny = true
	}

	return true, nil
}

// insert keeps entries in commit order. Evidence normally arrives in order, so
// this is usually an append; replay and tests can load out of order, and the
// ordering contract holds either way.
func (s *stream) insert(e entry) {
	i := sort.Search(len(s.entries), func(i int) bool {
		return s.entries[i].ordinal >= e.ordinal
	})
	s.entries = append(s.entries, entry{})
	copy(s.entries[i+1:], s.entries[i:])
	s.entries[i] = e
}

func (m *Memory) Get(ctx context.Context, logicalID string) (evidence.Envelope, bool, error) {
	if err := ctx.Err(); err != nil {
		return evidence.Envelope{}, false, err
	}

	m.mu.RLock()
	canonical, ok := m.byID[logicalID]
	m.mu.RUnlock()

	if !ok {
		return evidence.Envelope{}, false, nil
	}
	e, err := evidence.Unmarshal(canonical)
	if err != nil {
		// Stored bytes were canonical when accepted, so this cannot happen
		// without memory corruption. Surface it rather than returning a
		// zero envelope that a caller might treat as evidence.
		return evidence.Envelope{}, false, fmt.Errorf("stored evidence %s is unreadable: %w", logicalID, err)
	}
	return e, true, nil
}

func (m *Memory) Since(ctx context.Context, sourceID, lineage string, after evidence.Position, limit int) ([]evidence.Envelope, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	m.mu.RLock()
	s := m.streams[streamKey{sourceID: sourceID, lineage: lineage}]
	if s == nil {
		m.mu.RUnlock()
		return nil, nil
	}
	// Copy the ids out under the read lock, then decode outside it.
	start := sort.Search(len(s.entries), func(i int) bool {
		return s.entries[i].ordinal > after.Ordinal
	})
	ids := make([]string, 0, len(s.entries)-start)
	for _, e := range s.entries[start:] {
		if limit > 0 && len(ids) >= limit {
			break
		}
		ids = append(ids, e.logicalID)
	}
	m.mu.RUnlock()

	out := make([]evidence.Envelope, 0, len(ids))
	for _, id := range ids {
		e, ok, err := m.Get(ctx, id)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("stream references %s, which is not stored", id)
		}
		out = append(out, e)
	}
	return out, nil
}

// Accepted reports the highest position accepted for a lineage.
//
// This is safe to acknowledge only because a Source delivers in commit order:
// with in-order delivery the highest accepted position is also the watermark
// below which nothing is missing. A ledger cannot detect a gap on its own,
// because it does not know what it was never sent. Gap detection belongs with a
// live source, where the engine's own positions can be compared.
func (m *Memory) Accepted(ctx context.Context, sourceID, lineage string) (evidence.Position, bool, error) {
	if err := ctx.Err(); err != nil {
		return evidence.Position{}, false, err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	s := m.streams[streamKey{sourceID: sourceID, lineage: lineage}]
	if s == nil || !s.hasAny {
		// Deliberately not the zero position: a caller reading that as
		// "acknowledged up to zero" would be acknowledging evidence that was
		// never accepted.
		return evidence.Position{}, false, nil
	}
	return s.accepted, true, nil
}

// Len reports how many transactions are stored. Tests assert on it so that a
// run over an empty ledger cannot be mistaken for a run that found nothing.
func (m *Memory) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.byID)
}

// Meta is Ledger-shaped metadata for the memory ledger; see File.Meta.
func (m *Memory) Meta(ctx context.Context, sourceID, lineage string, after evidence.Position, limit int) ([]Meta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	s := m.streams[streamKey{sourceID: sourceID, lineage: lineage}]
	if s == nil {
		return nil, nil
	}
	var out []Meta
	for i := sort.Search(len(s.entries), func(i int) bool { return s.entries[i].ordinal > after.Ordinal }); i < len(s.entries); i++ {
		if limit > 0 && len(out) == limit {
			break
		}
		e := s.entries[i]
		out = append(out, Meta{Ordinal: e.ordinal, CommitTime: time.Unix(0, e.at).UTC(), Size: len(m.byID[e.logicalID])})
	}
	return out, nil
}

// Range decodes the records strictly after one position and at or before
// another; see File.Range.
func (m *Memory) Range(ctx context.Context, sourceID, lineage string, after, through evidence.Position) ([]evidence.Envelope, error) {
	all, err := m.Since(ctx, sourceID, lineage, after, 0)
	if err != nil {
		return nil, err
	}
	n := sort.Search(len(all), func(i int) bool { return all[i].Commit.Ordinal > through.Ordinal })
	clear(all[n:])
	return all[:n], nil
}

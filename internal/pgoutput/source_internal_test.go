package pgoutput

import (
	"context"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// The commit->resume map has no accessor, deliberately: nothing outside this
// package has any business reading it. That left two mutations alive in the
// external suite -- removing the prune, and removing the cap -- because neither
// changes anything an external test can see. Both are real properties (they are
// what keeps the map at the depth of what is outstanding rather than the length
// of the stream), so they are asserted here, from inside.

type countingTransport struct{ confirmed []uint64 }

func (c *countingTransport) Next(context.Context) ([]byte, error) { panic("not used") }
func (c *countingTransport) Confirm(_ context.Context, lsn uint64) error {
	c.confirmed = append(c.confirmed, lsn)
	return nil
}
func (c *countingTransport) Close() error { return nil }

// seed puts n transactions into the map as if they had been emitted, without
// running the decoder: these tests are about the bookkeeping, not the wire.
func seed(s *Source, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := 1; i <= n; i++ {
		commit := uint64(i * 100)
		// The REAL recording path, not a copy of it. Seeding the map directly
		// is what let "drop the cap" survive a mutation run.
		s.noteResume(commit, commit+8)
		s.emitted = commit
	}
}

func TestAcknowledgingDropsEverythingSettled(t *testing.T) {
	s := NewSource("s", "L", &countingTransport{})
	seed(s, 10)
	if len(s.resume) != 10 {
		t.Fatalf("seeded %d entries, want 10", len(s.resume))
	}

	// Acknowledge the fifth. Five are settled and must go; five are still
	// outstanding and must stay, because a caller may yet acknowledge them.
	if err := s.Acknowledge(context.Background(), evidence.Position{Ordinal: 500, Raw: "0/500"}); err != nil {
		t.Fatalf("acknowledging: %v", err)
	}
	if len(s.resume) != 5 {
		t.Fatalf("after acknowledging 5 of 10, %d entries remain; want 5 — settled entries are "+
			"not being dropped, so the map grows with the stream rather than with what is outstanding",
			len(s.resume))
	}
	for commit := range s.resume {
		if commit <= 500 {
			t.Errorf("entry %d is at or below the acknowledged position and should have been dropped", commit)
		}
	}
}

func TestTheResumeMapIsCapped(t *testing.T) {
	defer func(b int) { resumeBound = b }(resumeBound)
	resumeBound = 4

	s := NewSource("s", "L", &countingTransport{})
	seed(s, 100)
	if len(s.resume) != 4 {
		t.Fatalf("map holds %d entries with the cap at %d; unbounded growth on a stream that is "+
			"never acknowledged is the hazard this cap exists for", len(s.resume), resumeBound)
	}
}

// The cap drops the translation, never the safety. A transaction with no entry
// is acknowledged as itself, which is the LOWER of its two positions: the
// server redelivers it, and redelivery is idempotent because logical identity
// is stable. There is no path here that releases WAL early.
func TestAnUnmappedTransactionIsAcknowledgedAsItselfNotSkipped(t *testing.T) {
	tr := &countingTransport{}
	s := NewSource("s", "L", tr)
	seed(s, 3)
	s.mu.Lock()
	delete(s.resume, 300) // as if the cap had refused it
	s.mu.Unlock()

	if err := s.Acknowledge(context.Background(), evidence.Position{Ordinal: 300, Raw: "0/300"}); err != nil {
		t.Fatalf("acknowledging: %v", err)
	}
	if len(tr.confirmed) != 1 || tr.confirmed[0] != 300 {
		t.Fatalf("confirmed %v, want [300] — an unmapped position must be sent as itself, never "+
			"guessed forward", tr.confirmed)
	}
}

// A Commit whose end position is not past its commit position is refused
// rather than recorded.
//
// Equal is the ordinary case for it: there is nothing to translate, and an
// entry would be a no-op costing memory. BEHIND is the one that matters, and
// it cannot come from PostgreSQL -- pgoutput's end position is always past the
// commit record. It can come from a corrupted or hostile producer, and the
// consequence of recording it is confirming a position EARLIER than the
// transaction we are acknowledging. Safe in direction, wrong as a claim, and
// silent. This is the only mutation in this file's battery that survived until
// the case existed.
func TestAResumePositionThatIsNotAheadIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name        string
		commit, end uint64
	}{
		{"equal: nothing to translate", 500, 500},
		{"behind: impossible from postgres, and not to be trusted", 500, 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewSource("s", "L", &countingTransport{})
			s.noteResume(tc.commit, tc.end)
			if len(s.resume) != 0 {
				t.Fatalf("recorded %v; a resume position at or behind the commit position "+
					"must not be stored", s.resume)
			}

			// And the acknowledgement still confirms the commit position itself.
			s.mu.Lock()
			s.emitted = tc.commit
			s.mu.Unlock()
			tr := s.transport.(*countingTransport)
			if err := s.Acknowledge(context.Background(), evidence.Position{Ordinal: tc.commit, Raw: "0/x"}); err != nil {
				t.Fatalf("acknowledging: %v", err)
			}
			if len(tr.confirmed) != 1 || tr.confirmed[0] != tc.commit {
				t.Fatalf("confirmed %v, want [%d]", tr.confirmed, tc.commit)
			}
		})
	}
}

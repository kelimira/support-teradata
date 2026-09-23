// Package fixture is a Source that replays recorded envelopes from NDJSON.
//
// It exists so that detection work needs no database. Replay injects at the
// envelope boundary, bypassing engine decoding entirely, which is what makes
// determinism structural rather than aspirational: nothing downstream of this
// package can read a clock or a network.
package fixture

import (
	"context"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/source"
)

// Source replays a fixed, ordered set of envelopes.
type Source struct {
	id        string
	envelopes []evidence.Envelope

	// done releases producers whose caller walked away without cancelling.
	// Without it, a caller that reads one envelope and returns — the natural
	// shape once a rule has seen enough — parks a goroutine forever, and
	// neither channel is ever closed, so a later select on errs blocks too.
	done     chan struct{}
	closeOne sync.Once
}

var _ source.Source = (*Source)(nil)

// New builds a fixture source from envelopes already in memory.
//
// The slice is copied. Determinism is meant to be structural here, and a source
// whose contents the caller can still mutate after construction would replay
// differently on the second run.
func New(id string, envelopes []evidence.Envelope) *Source {
	staged := make([]evidence.Envelope, len(envelopes))
	copy(staged, envelopes)
	return &Source{id: id, envelopes: staged, done: make(chan struct{})}
}

// Open reads envelopes from an NDJSON stream and validates every one.
//
// Validation happens at load rather than lazily so that a malformed fixture
// fails where it can be fixed. A fixture that loads and replays garbage
// silently changes every result computed from it.
func Open(id string, r io.Reader) (*Source, error) {
	envelopes, err := evidence.ReadNDJSON(r)
	if err != nil {
		return nil, fmt.Errorf("fixture source %q: %w", id, err)
	}
	for i, e := range envelopes {
		if err := e.Validate(); err != nil {
			return nil, fmt.Errorf("fixture source %q: envelope %d (%s): %w", id, i, e.LogicalID(), err)
		}
	}
	return New(id, envelopes), nil
}

// OpenFile reads envelopes from an NDJSON file.
func OpenFile(id, path string) (*Source, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("fixture source %q: %w", id, err)
	}
	defer f.Close()
	return Open(id, f)
}

func (s *Source) ID() string { return s.id }

// Len reports how many envelopes are staged. Tests assert on this so that a
// run over an empty fixture cannot be mistaken for a run that found nothing.
func (s *Source) Len() int { return len(s.envelopes) }

// Envelopes replays in the order recorded. The fixture file's order IS the
// commit order; a fixture that is out of order is a broken fixture, and it is
// the corpus builder's job to keep it honest rather than this reader's job to
// silently sort it.
func (s *Source) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	out := make(chan evidence.Envelope)
	errs := make(chan error, 1)

	go func() {
		defer close(out)
		defer close(errs)
		for _, e := range s.envelopes {
			select {
			case out <- e:
			case <-ctx.Done():
				return
			case <-s.done:
				return
			}
		}
	}()

	return out, errs
}

// Close releases any producer still waiting on a reader. It is safe to call
// more than once, and safe to call while a replay is in flight.
func (s *Source) Close() error {
	s.closeOne.Do(func() { close(s.done) })
	return nil
}

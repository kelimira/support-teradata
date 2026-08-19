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

	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/source"
)

// Source replays a fixed, ordered set of envelopes.
type Source struct {
	id        string
	envelopes []evidence.Envelope
}

var _ source.Source = (*Source)(nil)

// New builds a fixture source from envelopes already in memory.
func New(id string, envelopes []evidence.Envelope) *Source {
	return &Source{id: id, envelopes: envelopes}
}

// Open reads envelopes from an NDJSON stream.
func Open(id string, r io.Reader) (*Source, error) {
	envelopes, err := evidence.ReadNDJSON(r)
	if err != nil {
		return nil, fmt.Errorf("fixture source %q: %w", id, err)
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
			}
		}
	}()

	return out, errs
}

func (s *Source) Close() error { return nil }

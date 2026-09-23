// Package dbwatch reads committed transactions from the dbwatch platform's
// event bus.
//
// This is the Source that makes Quell indifferent to the database engine. A
// MySQL connector and a PostgreSQL connector publish the same events, and
// nothing above internal/source can tell which produced them -- which is the
// entire reason for reading a bus rather than a replication stream.
//
// # Ordering, and the condition it rests on
//
// source.Source promises committed transactions IN COMMIT ORDER, and says so
// as a contract rather than an implementation detail: the recovery boundary and
// every rolling window depend on it.
//
// A reassembler emits a transaction when its LAST event arrives, so what comes
// out is completion order. Those are the same thing exactly when one producer
// publishes one transaction at a time -- and different the moment two producers
// share a stream, because a short transaction that started later can finish
// first.
//
// So: ONE PRODUCER PER STREAM. It is a deployment condition, stated here and
// checked at runtime rather than hoped for, and it is the mirror of the
// single-consumer condition ordering already rests on (docs 12.6.1). Where the
// condition is broken this reports it instead of quietly emitting transactions
// out of order, because a boundary computed from a shuffled stream is wrong in
// a way nothing downstream can detect.
//
// # Loss is counted, never terminal
//
// The bus loses events upstream in two measured ways: a consumer restart
// strands a whole read batch permanently, and MAXLEN trims the oldest silently
// (docs 12.6.2). Quell cannot prevent either.
//
// What it can do is refuse to build on the remains and make the loss countable.
// A refusal is NOT sent to the error channel: source.Source says a send there is
// terminal, and ending monitoring because one transaction arrived in pieces
// would turn expected upstream loss into a detector that stops. So refusals are
// counted and reported, and the counters are part of this type's surface so a
// supervisor can alarm on them.
package dbwatch

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/elastio/database-monitoring-agent/internal/bus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// Source turns bus events into committed transactions.
type Source struct {
	id       string
	consumer bus.Consumer
	log      *slog.Logger

	mu       sync.Mutex
	refused  int
	disorder int
}

// Option configures a Source.
type Option func(*Source)

// WithLogger sets where refusals are reported. Refusals are counted either way;
// this decides whether anybody reads about them at the time.
func WithLogger(l *slog.Logger) Option {
	return func(s *Source) { s.log = l }
}

// New returns a Source reading from consumer. The id names this source in every
// envelope and every finding.
func New(id string, consumer bus.Consumer, opts ...Option) *Source {
	s := &Source{id: id, consumer: consumer, log: slog.Default()}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// ID names this source.
func (s *Source) ID() string { return s.id }

// Refused reports transactions that did not arrive whole and were declined.
// Non-zero means evidence was lost upstream, not that Quell malfunctioned.
func (s *Source) Refused() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.refused
}

// Disordered reports transactions that completed out of commit order, which
// means the one-producer-per-stream condition is not being met.
func (s *Source) Disordered() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.disorder
}

// Envelopes streams committed transactions until the context is cancelled or
// the stream ends.
func (s *Source) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	out := make(chan evidence.Envelope)
	errs := make(chan error, 1)

	go func() {
		defer close(out)
		defer close(errs)

		events, busErrs := s.consumer.Events(ctx)
		r := bus.NewReassembler()

		// Per stream, NOT globally. A commit position is only meaningful
		// within one source and lineage -- comparing across them reads an
		// ordinary move to another stream as a transaction going backwards.
		// Measured on the corpus, which is 24 scenarios each starting low: a
		// global comparison reported 21 disordered transactions on a stream
		// that was in perfect order.
		lastOrdinal := map[string]uint64{}

		for {
			select {
			case err, ok := <-busErrs:
				if ok && err != nil {
					errs <- fmt.Errorf("bus: %w", err)
					return
				}
				busErrs = nil // drained; keep reading events

			case ev, ok := <-events:
				if !ok {
					s.reportUnclosed(r)
					return
				}

				env, err := r.Add(ev)
				if err != nil {
					// Counted, reported, and NOT terminal. See the package
					// comment: one incomplete transaction must not end
					// monitoring, because incomplete transactions are the
					// expected consequence of a bus that trims.
					s.mu.Lock()
					s.refused++
					s.mu.Unlock()
					s.log.Warn("refused a transaction that did not arrive whole",
						"source", s.id, "error", err)
					continue
				}
				if env == nil {
					continue
				}

				stream := env.SourceID + "\x00" + env.Lineage
				if prev, seen := lastOrdinal[stream]; seen && env.Commit.Ordinal < prev {
					// Out of commit order. Reported rather than silently
					// emitted: a window computed over a shuffled stream is
					// wrong in a way nothing downstream can detect.
					s.mu.Lock()
					s.disorder++
					s.mu.Unlock()
					s.log.Warn("a transaction completed out of commit order; "+
						"more than one producer is publishing to this stream",
						"source", s.id, "stream", stream,
						"commit", env.Commit.Ordinal, "previous", prev)
				}
				lastOrdinal[stream] = env.Commit.Ordinal

				select {
				case out <- *env:
				case <-ctx.Done():
					return
				}

			case <-ctx.Done():
				s.reportUnclosed(r)
				return
			}
		}
	}()

	return out, errs
}

// reportUnclosed says what was still being assembled when the stream ended.
//
// Held partials are not an error -- a stream can end mid-transaction for
// entirely ordinary reasons -- but they ARE evidence that did not arrive, and
// going quiet about them is how a shortfall becomes invisible.
func (s *Source) reportUnclosed(r *bus.Reassembler) {
	if n := r.Pending(); n > 0 {
		s.log.Warn("the stream ended with transactions still arriving",
			"source", s.id, "pending", n, "transactions", r.PendingIDs())
	}
	if n := r.Abandoned(); n > 0 {
		s.log.Warn("partial transactions were dropped because too many were held at once",
			"source", s.id, "abandoned", n)
	}
}

// Close releases the consumer.
func (s *Source) Close() error { return s.consumer.Close() }

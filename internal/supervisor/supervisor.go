// Package supervisor keeps a source running across the failures a database
// hands out routinely.
//
// # Why this exists
//
// Measured against a live server: one `docker restart` ended monitoring
// permanently.
//
//	PIPELINE ERROR: source rs: receive: receive message failed: unexpected EOF
//
// Correctly loud, and terminal. A restart, a failover, a
// `pg_terminate_backend`, or a network blip ended detection until a human
// noticed -- and `grep -iE "reconnect|retry|backoff"` over the whole tree
// returned one comment (#104).
//
// # The part that makes it worse than an outage
//
// While nothing is consuming it, the replication slot keeps its write-ahead log
// on the customer's primary. Measured: one abandoned slot over a single
// 150,000-row insert-and-delete cycle went from 400 bytes to 315 MB.
//
// So the failure sequence on a first deployment is that the consumer dies on a
// routine restart, nothing says so, and the product's own footprint begins
// consuming the disk of the database it was hired to protect. The design
// documents name that outcome exactly: "a tool that can fill a customer's
// pg_wal volume takes down their primary and never gets installed twice."
//
// # Why reconnecting is only safe now
//
// A reconnect resumes from the position the LEDGER vouches for, so everything
// after it is redelivered and re-accepted. Against the in-memory ledger that
// meant replaying into a store that had just forgotten everything, which is a
// different kind of loss. `ledger.OpenFile` (#102) is what makes this
// recoverable rather than merely repeated.
//
// # What this does NOT decide
//
// It reports; it does not alarm. What counts as "degraded" -- how quiet a
// stream may go before somebody is woken -- is a policy question with a real
// cost on both sides, and what a retention valve does when the budget is
// crossed is #88. Both are left to the caller, which is why every observation
// here goes to a callback rather than to a threshold.
package supervisor

import (
	"context"
	"fmt"
	"time"

	"github.com/kelimira/quell/internal/ledger"
	"github.com/kelimira/quell/internal/pipeline"
	"github.com/kelimira/quell/internal/source"
)

// Connect builds a source positioned to resume from what the ledger holds.
//
// It is called again for every attempt, so it must produce a FRESH connection
// rather than return one it is holding: a reconnect exists precisely because
// the previous one is unusable.
type Connect func(ctx context.Context) (source.Source, error)

// Event is one thing the supervisor saw. It carries facts and no judgement --
// see the package comment on why there is no threshold here.
type Event struct {
	// Attempt counts from 1 for the first connection.
	Attempt int

	// Err is why the last run ended, or nil when a run ended cleanly.
	Err error

	// Ran is how long the source lasted before it stopped.
	Ran time.Duration

	// Backoff is how long the supervisor is about to wait. Zero on the first
	// attempt and on a clean end.
	Backoff time.Duration
}

// Options configure a Supervisor.
type Options struct {
	// Backoff returns how long to wait before attempt n (1-based). A caller
	// that wants jitter adds it here; a test that wants determinism returns a
	// constant. Nil means DefaultBackoff.
	Backoff func(attempt int) time.Duration

	// Observe is called after every run ends, before the wait. Nil discards
	// the events, which is allowed and is the thing #104 says must stop being
	// the default: the supervisor still reconnects, but nobody learns that it
	// had to.
	Observe func(Event)

	// MaxAttempts stops after this many failed attempts. Zero means never stop,
	// which is what a long-running deployment wants; a test wants a small one.
	MaxAttempts int
}

// DefaultBackoff grows from a second to a minute.
//
// A minute rather than longer because the cost of waiting is not just missed
// detection: the slot holds write-ahead log for the whole outage, on the
// customer's disk.
func DefaultBackoff(attempt int) time.Duration {
	d := time.Second << uint(min(attempt-1, 6))
	if d > time.Minute {
		d = time.Minute
	}
	return d
}

// Supervisor runs a source, and runs it again when it stops.
type Supervisor struct {
	connect Connect
	led     ledger.Ledger
	opts    Options
}

// New returns a Supervisor. It does not connect; Run does.
func New(connect Connect, led ledger.Ledger, opts Options) *Supervisor {
	if opts.Backoff == nil {
		opts.Backoff = DefaultBackoff
	}
	return &Supervisor{connect: connect, led: led, opts: opts}
}

// Run supervises until the context is cancelled, or until MaxAttempts failures.
//
// A cancelled context is a clean stop and returns nil: it is how a caller says
// "stop", and reporting that as a failure would make an orderly shutdown
// indistinguishable from the outage this package exists to survive.
func (s *Supervisor) Run(ctx context.Context) error {
	// TWO COUNTERS, because they answer two different questions.
	//
	// `attempt` is how many times we have tried, and it never resets: a command
	// with MaxAttempts has to finish, and a database that flaps forever must
	// still be given up on rather than retried until the heat death.
	//
	// `consecutive` drives the BACKOFF, and a healthy run resets it. Without
	// that, the wait only ever grows: measured over seven separate, well-spaced
	// outages the sequence was 1s 2s 4s 8s 16s 32s 1m 1m 1m, so a database
	// restarted weekly reaches a sixty-second reconnect delay after seven
	// restarts -- and the slot holds write-ahead log for every second of it.
	//
	// WHAT COUNTS AS HEALTHY IS NOT A CONSTANT HERE, deliberately. The rule is
	// that a run which outlasted the wait before it has earned the reset: the
	// backoff is this system's own estimate of how long until trying again is
	// worthwhile, so a stream that then stayed up longer than that estimate has
	// superseded the failure with evidence. It scales by itself -- at a
	// one-second backoff a second of uptime is enough, at a minute it takes a
	// minute -- which is right, because the longer it has been broken the more
	// uptime should be needed to earn the trust back. Picking a threshold
	// instead would have been a number to argue about forever.
	var (
		attempt     int
		consecutive int
		lastWait    time.Duration
	)
	for {
		attempt++
		started := time.Now()
		err := s.once(ctx)
		ran := time.Since(started)

		if ran > lastWait {
			consecutive = 0
		}
		consecutive++

		if ctx.Err() != nil {
			return nil
		}
		if err == nil {
			// The stream ended by itself. That is a fixture running out, not a
			// database, and looping on it would spin.
			s.observe(Event{Attempt: attempt, Ran: ran})
			return nil
		}

		if s.opts.MaxAttempts > 0 && attempt >= s.opts.MaxAttempts {
			s.observe(Event{Attempt: attempt, Err: err, Ran: ran})
			return fmt.Errorf("supervisor gave up after %d attempt(s): %w", attempt, err)
		}

		wait := s.opts.Backoff(consecutive)
		lastWait = wait
		s.observe(Event{Attempt: attempt, Err: err, Ran: ran, Backoff: wait})

		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return nil
		}
	}
}

// once connects and runs one pipeline to completion or failure.
func (s *Supervisor) once(ctx context.Context) error {
	src, err := s.connect(ctx)
	if err != nil {
		return fmt.Errorf("connecting: %w", err)
	}
	// Closed on every path. A source left open holds the replication slot's
	// connection, and the next attempt would compete with it for the slot --
	// PostgreSQL permits one consumer per slot, so leaking one turns a
	// recoverable outage into a permanent one.
	defer src.Close()

	if err := pipeline.New(src, s.led).Run(ctx); err != nil {
		// THE SUPERVISOR'S CONTEXT DECIDES, not the shape of the error.
		//
		// This asked `errors.Is(err, context.Canceled)`, so a source error that
		// merely WRAPPED a cancellation ended the loop: Run returned nil after
		// one attempt and the Observe event reported Err nil -- i.e. the caller
		// was told the stream had ended by itself, which the package comment
		// says must never happen for a live source. That is #104's outcome
		// arriving through a different door, with no error anywhere to see.
		//
		// A cancellation that did not come from this supervisor's context is
		// somebody else's cancellation, and for a live source it is an outage
		// like any other.
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	return nil
}

func (s *Supervisor) observe(e Event) {
	if s.opts.Observe != nil {
		s.opts.Observe(e)
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

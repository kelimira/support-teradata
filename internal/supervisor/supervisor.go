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

	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/pipeline"
	"github.com/elastio/database-monitoring-agent/internal/source"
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

	// Ran is how long the source STREAMED before it stopped -- measured from
	// after the connection succeeded, so a slow failing connect reads as zero
	// rather than as uptime. Its doc always said "how long the source lasted";
	// it now measures that rather than the whole attempt.
	Ran time.Duration

	// Consecutive is the failure count driving the backoff, which resets when a
	// run outlasts the wait before it. Attempt does not reset, so the two
	// diverge -- and without this an operator watching "attempt 47" beside
	// "reconnecting in 1s" cannot tell a working reset from a broken backoff.
	Consecutive int

	// Backoff is how long the supervisor is about to wait. Zero on the first
	// attempt and on a clean end.
	Backoff time.Duration
}

// Options configure a Supervisor.
type Options struct {
	// Backoff returns how long to wait after n CONSECUTIVE failures (1-based),
	// which is not the attempt number: a run that outlasts its wait resets the
	// consecutive count while the attempt count keeps climbing. A caller that
	// wants jitter adds it here; a test that wants determinism returns a
	// constant. Nil means DefaultBackoff.
	//
	// The parameter was named `attempt` and documented as the attempt number
	// until the reset landed, which silently changed what any custom curve was
	// keyed on.
	Backoff func(consecutive int) time.Duration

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
func DefaultBackoff(consecutive int) time.Duration {
	d := time.Second << uint(min(consecutive-1, 6))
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
	// that the wait only ever grows. DERIVED RATHER THAN MEASURED, because it
	// is checkable: DefaultBackoff(1..9) is
	//
	//	1s 2s 4s 8s 16s 32s 1m 1m 1m
	//
	// so the SEVENTH consecutive failure reaches the one-minute cap and every
	// one after it waits a minute. A database restarted weekly gets there in
	// seven restarts, and the slot holds write-ahead log for every second of
	// the wait.
	//
	// (An earlier version of this comment cited "seven outages" beside that
	// nine-value list. Seven outages produce seven waits. The list is the
	// function's output, not a measurement, and saying which it is makes the
	// claim checkable instead of merely repeated.)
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
		ran, err := s.once(ctx)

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
		s.observe(Event{Attempt: attempt, Consecutive: consecutive, Err: err, Ran: ran, Backoff: wait})

		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return nil
		}
	}
}

// once connects and runs one pipeline to completion or failure.
// once connects and runs one pipeline to completion or failure, returning how
// long it was STREAMING -- which is not how long the attempt took.
//
// THE DIFFERENCE IS THE WHOLE CORRECTNESS OF THE BACKOFF RESET. connect() is
// inside the attempt and outside the stream, and a failing connect can take
// seconds: a TCP blackhole, a DNS timeout, TLS to a hung middlebox, a primary
// in crash recovery, a proxy that queues. Counting that as uptime meant the
// SLOWER a server was at refusing you, the more completely the backoff was
// disabled. Measured against a server that always refuses:
//
//	refuses in 0ms     waits 20ms 40ms 80ms 160ms   escalates
//	refuses in 150ms   waits 20ms 20ms 20ms 20ms    pinned
//
// Same server, same error, nothing resembling health -- the only variable was
// how slowly it said no. Exactly inverted from the intent, and a connection
// storm against a database that is already struggling.
func (s *Supervisor) once(ctx context.Context) (time.Duration, error) {
	src, err := s.connect(ctx)
	if err != nil {
		// Never streamed. Zero, so no wait can be outlasted.
		return 0, fmt.Errorf("connecting: %w", err)
	}
	// Closed on every path. A source left open holds the replication slot's
	// connection, and the next attempt would compete with it for the slot --
	// PostgreSQL permits one consumer per slot, so leaking one turns a
	// recoverable outage into a permanent one.
	defer src.Close()

	streaming := time.Now()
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
			return time.Since(streaming), nil
		}
		return time.Since(streaming), err
	}
	return time.Since(streaming), nil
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

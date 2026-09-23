// Package source is the boundary between Quell and a database engine.
//
// Everything above this line is engine-neutral: it reads evidence.Envelope and
// nothing else. Everything below it is engine-specific and confined to one
// package per engine. Adding MySQL or MariaDB means adding an implementation
// here; it must not require a change to evidence, the ledger, features or rules.
//
// The interface has two implementations by design. A fixture source replays
// recorded envelopes, which is what lets detection work proceed with no
// database at all. A live source decodes an engine's replication stream.
package source

import (
	"context"
	"errors"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// Source produces committed transactions in commit order.
//
// Ordering is part of the contract, not an accident of implementation. The
// recovery boundary and every rolling window depend on it, and a source that
// cannot guarantee it cannot be used.
type Source interface {
	// ID names this source. It appears in every envelope and in every finding.
	ID() string

	// Envelopes streams committed transactions until the context is cancelled
	// or the stream ends. Both channels are closed on exit. A send on errs is
	// terminal: the caller should stop reading envelopes.
	Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error)

	// Close releases whatever the source holds. It is safe to call more than
	// once.
	Close() error
}

// ErrEndOfStream means the source's stream ended: the server closed it, or the
// recorded evidence ran out. It is not a failure and it is not nothing.
//
// PostgreSQL sends CopyDone on a graceful walsender shutdown AND on
// pg_terminate_backend, so at the transport this arrived as a bare io.EOF and
// travelled up indistinguishable from a real read failure. The pipeline wrapped
// any non-nil error into its return value, so a clean shutdown and a broken
// connection produced the same thing -- and the workaround in the tests was
// `errors.Is(err, io.EOF)`, which is the shape an operator copies to the wrong
// altitude and swallows real failures with (#105).
//
// A NAMED SENTINEL RATHER THAN io.EOF, because io.EOF can arrive from any read
// in any dependency and matching on it says "something, somewhere, ended".
//
// IT IS DELIBERATELY STILL AN ERROR. For a live source the stream ending is an
// OUTAGE -- the server restarted, the backend was terminated -- and something
// has to reconnect. internal/supervisor reconnects on any error and stops on
// nil, so classifying this as a clean end would make a server restart look like
// "the data ran out" and stop monitoring, which is the defect #104 exists to
// prevent. A fixture that runs out closes its channels without sending
// anything, and that is what a clean end looks like.
var ErrEndOfStream = errors.New("the source's stream ended")

// Checkpointer is implemented by sources that can resume, and by those whose
// progress must never run ahead of durable evidence.
//
// It is deliberately separate from Source: a fixture source has no checkpoint
// to keep, and forcing one on it would be a method that exists only to return
// nil. A live source that acknowledges a position it has not durably retained
// creates a silent gap, so this is where that rule is enforced.
type Checkpointer interface {
	// Acknowledge reports the position whose evidence is durably accepted.
	// Implementations must never advance the engine beyond it.
	Acknowledge(ctx context.Context, pos evidence.Position) error
}

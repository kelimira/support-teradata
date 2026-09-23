// Package pipeline joins a source to the ledger and decides when the source may
// let go of what it has sent.
//
// It exists for one rule, and the rule is the reason the whole system can claim
// its record is complete:
//
//	A source may never acknowledge a position whose evidence is not durably
//	accepted.
//
// Get that backwards and the failure is silent and permanent. PostgreSQL frees
// the WAL behind an acknowledged position, so evidence not already stored is
// gone — there is no later run that can recover it, no retry, and nothing
// downstream that can tell the difference between a transaction that never
// happened and one that was dropped between the socket and the disk.
//
// Everything else here is ordinary. This one ordering is not.
package pipeline

import (
	"context"
	"errors"
	"fmt"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/source"
)

// Pipeline moves evidence from one source into the ledger.
type Pipeline struct {
	src source.Source
	led ledger.Ledger

	// ack is nil for sources that have nothing to acknowledge — a fixture
	// source has no checkpoint to keep. That is why Checkpointer is a separate
	// interface rather than a method on Source returning nil.
	ack source.Checkpointer

	// observed counts what passed through, so a caller can tell a run that
	// processed nothing from one that never started.
	accepted  int
	duplicate int
	acked     int
	through   evidence.Position
}

// New joins a source to a ledger. If the source can checkpoint, it will be
// acknowledged; if not, evidence is still stored and nothing is acknowledged.
func New(src source.Source, led ledger.Ledger) *Pipeline {
	p := &Pipeline{src: src, led: led}
	if c, ok := src.(source.Checkpointer); ok {
		p.ack = c
	}
	return p
}

// Stats reports what the run did.
func (p *Pipeline) Stats() (accepted, duplicate, acknowledged int) {
	return p.accepted, p.duplicate, p.acked
}

// Run streams until the source ends or the context is cancelled.
//
// Every transaction is accepted before anything is acknowledged, and an
// acknowledgement failure stops the run rather than being retried silently: a
// source that believes it has checkpointed further than it has will resume from
// the wrong place, and the gap between the two is evidence nobody will look for.
func (p *Pipeline) Run(ctx context.Context) error {
	envelopes, errs := p.src.Envelopes(ctx)

	for env := range envelopes {
		// Accept FIRST. The ledger refuses invalid evidence and reports
		// redelivery as "not new" rather than as an error, so the only failure
		// here is a real one.
		fresh, err := p.led.Accept(ctx, env)
		if err != nil {
			if errors.Is(err, ledger.ErrConflictingEvidence) {
				// Two different transactions under one logical id. That is an
				// identity collision, not a retry, and continuing would record
				// whichever arrived first as the truth.
				//
				// This arm used to be byte-identical to the one below, so the
				// comment described a distinction the code did not make and a
				// mutation deleting the branch was equivalent. Saying which of
				// the two happened is the whole value: a collision means the
				// identity scheme is wrong, and a caller that cannot tell it
				// from a transient failure will retry forever.
				return fmt.Errorf(
					"accepting %s: two different transactions share this logical id, so the "+
						"identity is not unique and one of them would be recorded as the "+
						"other: %w", env.LogicalID(), err)
			}
			return fmt.Errorf("accepting %s: %w", env.LogicalID(), err)
		}
		if fresh {
			p.accepted++
		} else {
			p.duplicate++
		}

		// ONLY NOW, and the position comes from the LEDGER rather than from the
		// envelope in hand.
		//
		// Acknowledging env.Commit would assume the accept covered exactly that
		// and that nothing earlier is outstanding. Asking the ledger what it
		// holds removes the assumption: its own contract says the flag is false
		// when nothing is accepted, so that "an empty ledger cannot be misread
		// as acknowledged up to position zero". That is the defect its comment
		// records the prototype shipping — advancing the replication position on
		// receipt, so a crash produced a silent gap and anyone able to crash the
		// engine got a free blind window.
		if p.ack == nil {
			continue
		}
		through, ok, err := p.led.Accepted(ctx, env.SourceID, env.Lineage)
		if err != nil {
			return fmt.Errorf("asking the ledger what is accepted for %s/%s: %w", env.SourceID, env.Lineage, err)
		}
		if !ok {
			// The ledger accepted this transaction a moment ago and now reports
			// nothing accepted. Something is wrong with the ledger, and
			// acknowledging on a guess is how WAL gets released for evidence
			// that is not there.
			return fmt.Errorf("the ledger reports nothing accepted for %s/%s immediately after accepting %s",
				env.SourceID, env.Lineage, env.LogicalID())
		}
		// CAPPED AT WHAT THIS PROCESS HAS SEEN, and only there.
		//
		// A durable ledger legitimately holds MORE than the current process has
		// received -- that is what a ledger surviving the process means. On a
		// restart the ledger's highest accepted position can therefore be ahead
		// of the transaction in hand, and a source is right to refuse a position
		// it never emitted: releasing WAL for transactions nobody has seen is
		// the one irreversible mistake here.
		//
		// Both guards are correct, and together they deadlocked. The first
		// redelivered transaction after a restart produced
		//
		//	refusing to acknowledge 0/2B9A1B28: this source has emitted evidence
		//	only up to 0/2B993E10
		//
		// which stopped the run. Nothing was ever confirmed, so the slot stayed
		// where it was, so the next run met the same state -- self-sustaining,
		// with pg_wal growing behind it (#153).
		//
		// The minimum satisfies both. When the ledger is BEHIND the envelope,
		// something earlier is outstanding and the ledger's answer is the one
		// that must win -- which is the whole reason the ledger is asked, and it
		// still does. The cap only bites when the ledger is AHEAD, where the
		// envelope's position is itself durable and seen. Replaying forward then
		// walks the acknowledged position up to the ledger's, so the slot
		// catches up rather than stalling.
		if env.Commit.Before(through) {
			through = env.Commit
		}
		if err := p.ack.Acknowledge(ctx, through); err != nil {
			return fmt.Errorf("acknowledging %s after accepting it: %w", through.Raw, err)
		}
		p.acked++
		p.through = through
	}

	// The error channel is closed after the envelope channel, so this cannot
	// block. A source that ended cleanly sends nothing.
	if err := <-errs; err != nil {
		return fmt.Errorf("source %s: %w", p.src.ID(), err)
	}
	return nil
}

// AcknowledgedThrough reports the last position acknowledged, or the zero
// position if none was. Useful to a caller deciding whether a restart will
// resume or replay.
func (p *Pipeline) AcknowledgedThrough() evidence.Position { return p.through }

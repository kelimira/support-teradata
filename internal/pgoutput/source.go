package pgoutput

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/source"
)

// Transport is the live connection, behind an interface.
//
// The seam exists for two reasons. It makes the source testable without a
// database, which is the same reason M1 and M2 need none. And it keeps the
// PostgreSQL driver decision out of everything above it: nothing in this file
// knows whether the bytes arrive over a replication connection, from a file, or
// from a test.
type Transport interface {
	// Next returns the next protocol message, blocking until one arrives.
	// It returns io.EOF when the stream ends.
	//
	// THE RETURNED SLICE IS VALID ONLY UNTIL THE NEXT CALL TO Next. A live
	// transport hands back a window into the driver's receive buffer, which is
	// refilled in place; measured against a real server, 77 of 181 retained
	// payloads had been overwritten by later messages. Anything a consumer keeps
	// must be copied, and the decoder does copy -- every string and every column
	// value is allocated fresh.
	//
	// This is stated here rather than only in the implementation because it is a
	// property of the SEAM: a second transport that copies would be correct but
	// wasteful, and a future consumer that retains would be silently wrong. The
	// mutation that makes Next copy defensively survives the entire suite, which
	// is exactly why the hazard has to be written down.
	Next(ctx context.Context) ([]byte, error)

	// Confirm tells the server that everything up to lsn is durably stored, so
	// it may release the WAL behind it. THIS IS THE IRREVERSIBLE ONE: once the
	// server drops that WAL, evidence not already retained is gone for good.
	Confirm(ctx context.Context, lsn uint64) error

	Close() error
}

// Source streams committed transactions from a live PostgreSQL.
//
// It implements source.Source and source.Checkpointer. The two are separate
// deliberately, and the separation is the whole safety property: this type emits
// evidence and NEVER tells the server it may release WAL. Only Acknowledge does
// that, and only the pipeline calls it, after the ledger has durably accepted
// what was emitted.
type Source struct {
	id        string
	transport Transport
	stream    *Stream

	mu sync.Mutex
	// emitted is the commit position of the last envelope handed out. Nothing
	// may be acknowledged past it: the server would release WAL for a
	// transaction this source never produced, and the gap would be silent and
	// permanent.
	emitted uint64
	// confirmed is the last position sent to the server, so a retry or an
	// out-of-order acknowledgement cannot move it backwards.
	//
	// Held in COMMIT space, like emitted and like every position a caller
	// hands us -- not in the resume space actually written to the wire. The
	// translation happens at the transport call and nowhere else, so that
	// acknowledging the same transaction twice stays the no-op it has always
	// been. Storing the resume position here instead would make the second
	// acknowledgement of a commit look like an attempt to rewind, and it would
	// be refused as one.
	confirmed uint64
	// resume maps an emitted transaction's commit position to the position the
	// stream may restart from -- pgoutput's Commit carries both, and they are
	// not the same number (#105).
	//
	// Bounded, and the bound is safe in one direction only. A missing entry
	// means the commit position is acknowledged as itself, which makes the
	// server redeliver that one transaction; redelivery is idempotent because
	// logical identity is stable. There is no entry whose absence could
	// release WAL early, because the fallback is always the LOWER of the two
	// positions. Losing this map costs a duplicate, never a gap.
	resume map[uint64]uint64
}

// resumeBound caps the outstanding commit->resume entries.
//
// One entry is added per emitted transaction and every entry at or below an
// acknowledged position is dropped, so the live depth is the number of
// transactions accepted but not yet acknowledged -- one, on the pipeline's
// path, which acknowledges each transaction before reading the next. The cap
// exists for a caller that acknowledges rarely or never, and #107 is the wider
// question of what bounds the live path.
// A var rather than a const so the internal tests can lower it and drive the
// cap for real; nothing outside this package can see it.
var resumeBound = 1 << 16

// NewSource returns a source reading from transport.
func NewSource(id, lineage string, transport Transport) *Source {
	s := &Source{
		id:        id,
		resume:    map[uint64]uint64{},
		transport: transport,
		stream:    NewStream(id, lineage),
	}
	// A transport that can advance an idle slot is told when it is safe to.
	// See replication.Conn.SetSettled for why a quiet database needs this.
	if t, ok := transport.(interface{ SetSettled(func() bool) }); ok {
		t.SetSettled(s.Settled)
	}
	return s
}

// Settled reports that this source holds nothing in flight: no transaction is
// partly assembled, and every envelope it emitted has been acknowledged, which
// the pipeline only does once the ledger holds it.
//
// It is called from inside transport.Next, on the goroutine that also calls
// stream.Apply, so reading the stream's open transaction here cannot race with
// one being assembled. emitted is set BEFORE an envelope is handed downstream,
// so there is no moment at which an envelope is on its way and this is true.
//
// Exported so a caller with a stricter idea of "in flight" can compose it: the
// agent also refuses to advance while its ledger holds evidence the server has
// not yet accepted a window for, and registers that conjunction on the
// transport in place of this.
func (s *Source) Settled() bool {
	if s.stream.InTransaction() {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.emitted == s.confirmed
}

func (s *Source) ID() string { return s.id }

// TransformChanges applies f to every change as it is decoded; see
// Stream.SetChangeTransform. Call it before Envelopes.
func (s *Source) TransformChanges(f func(evidence.Change) evidence.Change) {
	s.stream.SetChangeTransform(f)
}

// SetBudget bounds how much of one open transaction is held; see
// Stream.SetBudget. Call it before Envelopes.
func (s *Source) SetBudget(b Budget) { s.stream.SetBudget(b) }

// Envelopes streams committed transactions until the context is cancelled or
// the transport ends. Both channels are closed on exit.
//
// A decode error is TERMINAL rather than skipped. A stream that steps over what
// it could not read produces a record that is silently short, which downstream
// is indistinguishable from a quiet database — and this source's entire purpose
// is that the two are distinguishable.
func (s *Source) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	out := make(chan evidence.Envelope)
	errs := make(chan error, 1)

	go func() {
		defer close(out)
		defer close(errs)

		for {
			raw, err := s.transport.Next(ctx)
			if err != nil {
				// Context cancellation is an ordinary exit and says nothing.
				//
				// End-of-stream is named rather than passed through as a bare
				// io.EOF: PostgreSQL sends CopyDone both on a graceful walsender
				// shutdown and on pg_terminate_backend, so at this altitude the
				// two are the same event and a caller matching io.EOF would also
				// swallow a read failure from anywhere else (#105).
				//
				// Still an error, deliberately. For a live source a stream that
				// ends is an outage and something has to reconnect; see
				// source.ErrEndOfStream.
				if ctx.Err() == nil {
					if errors.Is(err, io.EOF) {
						err = fmt.Errorf("%w: %w", source.ErrEndOfStream, err)
					}
					errs <- err
				}
				return
			}

			msg, err := Decode(raw)
			if err != nil {
				errs <- fmt.Errorf("decoding message: %w", err)
				return
			}

			env, err := s.stream.Apply(msg)
			if err != nil {
				errs <- fmt.Errorf("assembling transaction: %w", err)
				return
			}
			if env == nil {
				continue
			}

			s.mu.Lock()
			// Commit, not Begin — though on this protocol they are the same
			// number, and that is worth knowing rather than rediscovering.
			// pgoutput's Begin message carries the transaction's FINAL lsn,
			// which is its commit lsn; the protocol has no separate begin
			// position. Substituting Begin here is therefore an EQUIVALENT
			// mutation, verified across the capture rather than assumed. Commit
			// is written because it is the one that is defined to mean this.
			s.emitted = env.Commit.Ordinal
			// Commit is identity and must not change; the resume position is a
			// separate fact about the same transaction, kept beside it rather
			// than in it. Putting it in the envelope would make it evidence,
			// and it is not -- it is a detail of one engine's transport that
			// no downstream stage can act on.
			if c, ok := msg.(Commit); ok {
				s.noteResume(env.Commit.Ordinal, c.EndLSN)
			}
			s.mu.Unlock()

			select {
			case out <- *env:
			case <-ctx.Done():
				return
			}
		}
	}()

	return out, errs
}

// noteResume records where the stream may restart after the transaction that
// commits at commitLSN. Caller holds s.mu.
//
// A method rather than four lines inline because it is the half of the pairing
// that the tests could otherwise only reach by reimplementing it -- and a test
// that reimplements the rule it is checking verifies its own copy. Dropping the
// cap survived a mutation run for exactly that reason.
func (s *Source) noteResume(commitLSN, endLSN uint64) {
	if endLSN <= commitLSN {
		// Nothing to translate; the fallback in Acknowledge is already this
		// number. Storing it would be a no-op that costs memory.
		return
	}
	if len(s.resume) >= resumeBound {
		// Refusing the new entry rather than evicting an old one. Both are
		// safe -- a missing entry costs one redelivery -- but the outstanding
		// entries were promised to a caller that has not acknowledged yet,
		// and the newest transaction is the one most likely to be superseded.
		return
	}
	s.resume[commitLSN] = endLSN
}

// Acknowledge tells the server it may release WAL up to pos.
//
// Two refusals, and both prevent permanent evidence loss rather than tidiness:
//
// Acknowledging a position this source never emitted would release WAL for
// transactions nobody has seen. The gap is silent, and unlike most defects here
// it cannot be repaired afterwards — the WAL is gone.
//
// Acknowledging backwards is refused as a no-op rather than sent. PostgreSQL
// would ignore it, but a caller that believes it has rewound the stream is
// mistaken about what is retained, and silence would confirm the mistake.
func (s *Source) Acknowledge(ctx context.Context, pos evidence.Position) error {
	s.mu.Lock()
	emitted, confirmed := s.emitted, s.confirmed
	s.mu.Unlock()

	if pos.Ordinal > emitted {
		return fmt.Errorf("refusing to acknowledge %s: this source has emitted evidence only up to %s, "+
			"and releasing WAL past that would lose transactions nobody has seen",
			pos.Raw, evidence.Position{Ordinal: emitted, Raw: lsn(emitted)}.Raw)
	}
	if pos.Ordinal < confirmed {
		return fmt.Errorf("refusing to acknowledge %s: %s is already confirmed, and a source cannot un-release WAL",
			pos.Raw, lsn(confirmed))
	}
	if pos.Ordinal == confirmed {
		return nil
	}

	// The commit position identifies the transaction. It is NOT where the
	// stream may resume: pgoutput's Commit carries an end position as well,
	// one record further on, and confirming the commit position leaves the
	// server decoding from the commit record itself. Every reconnect then
	// redelivers the last confirmed transaction.
	//
	// That was harmless while the ledger deduplicated it, and it is why a
	// restart LOOKED like a clean resume in #102 -- the run that had lost nine
	// transactions received exactly one and reported success.
	s.mu.Lock()
	send, translated := s.resume[pos.Ordinal]
	if !translated {
		send = pos.Ordinal
	}
	s.mu.Unlock()

	if err := s.transport.Confirm(ctx, send); err != nil {
		return fmt.Errorf("confirming %s: %w", pos.Raw, err)
	}

	s.mu.Lock()
	s.confirmed = pos.Ordinal
	// Everything at or below the acknowledged commit is settled. Dropping it
	// here is what keeps the map at the depth of what is outstanding rather
	// than at the length of the stream.
	for commit := range s.resume {
		if commit <= pos.Ordinal {
			delete(s.resume, commit)
		}
	}
	s.mu.Unlock()
	return nil
}

// Confirmed reports the last position the server was told about, so a caller can
// tell how much WAL the slot is still retaining on our account.
func (s *Source) Confirmed() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.confirmed
}

func (s *Source) Close() error { return s.transport.Close() }

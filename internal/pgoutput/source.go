package pgoutput

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/source"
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
	confirmed uint64
}

// NewSource returns a source reading from transport.
func NewSource(id, lineage string, transport Transport) *Source {
	return &Source{
		id:        id,
		transport: transport,
		stream:    NewStream(id, lineage),
	}
}

func (s *Source) ID() string { return s.id }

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

	if err := s.transport.Confirm(ctx, pos.Ordinal); err != nil {
		return fmt.Errorf("confirming %s: %w", pos.Raw, err)
	}

	s.mu.Lock()
	s.confirmed = pos.Ordinal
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

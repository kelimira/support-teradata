// Command quell-stream reads committed transactions from a live PostgreSQL and
// writes them as evidence.
//
// THIS IS THE CONNECTOR. cmd/quell-capture says of itself "MEASUREMENT
// INSTRUMENT, NOT THE CONNECTOR" -- it parses recorded `test_decoding` text,
// which is a text format that cannot distinguish an absent column from a NULL
// one and which the demo was using as its source of evidence. This uses
// internal/replication and internal/pgoutput: the binary protocol, the
// relation's own key flags, and the three-state contract intact.
//
// docs/design/integration.md §12 draws a CDC connector layer feeding the rest
// of the system. Until this existed the drawn box was occupied by a measurement
// instrument, and the difference is not cosmetic: §12.5.1 measured a text
// decoder keeping one column of four on an ordinary table.
//
// # It never creates or drops a slot
//
// A slot is what holds write-ahead log on the server, so creating one is an
// operational act with a disk-space consequence and dropping one destroys the
// client's place in the stream. Both belong to whoever runs the database.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/ledger"
	"github.com/kelimira/quell/internal/pgoutput"
	"github.com/kelimira/quell/internal/pipeline"
	"github.com/kelimira/quell/internal/replication"
	"github.com/kelimira/quell/internal/retention"
	"github.com/kelimira/quell/internal/source"
)

func main() {
	dsn := flag.String("dsn", os.Getenv("QUELL_PG_DSN"), "PostgreSQL connection string; defaults to $QUELL_PG_DSN")
	slot := flag.String("slot", "", "an existing logical replication slot using the pgoutput plugin")
	publication := flag.String("publication", "", "the publication whose tables are streamed")
	sourceID := flag.String("source", "quell", "source id to stamp on the evidence")
	lineage := flag.String("lineage", "1", "lineage to stamp on the evidence")
	out := flag.String("out", "-", `write NDJSON here; "-" means stdout`)
	idle := flag.Duration("idle", 2*time.Second, "stop once the stream has been quiet this long")
	ledgerPath := flag.String("ledger", "",
		"durable ledger to accept evidence into before acknowledging the replication position")
	quiet := flag.Bool("quiet", false, "stream without reporting progress")
	flag.Parse()

	switch {
	case *dsn == "":
		fail("no -dsn and no QUELL_PG_DSN")
	case *slot == "":
		fail("-slot is required; this command never creates one, because a slot holds write-ahead log on the server")
	case *publication == "":
		fail("-publication is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	conn, err := replication.Connect(ctx, replication.Options{
		ConnString:  *dsn,
		Slot:        *slot,
		Publication: *publication,
	})
	if err != nil {
		fail("connecting: %v", err)
	}
	defer conn.Close()

	if *ledgerPath == "" {
		fail("-ledger is required; a source may only acknowledge a position whose " +
			"evidence is durably accepted, and without a ledger there is nowhere to accept it")
	}
	led, err := ledger.OpenFile(*ledgerPath)
	if err != nil {
		fail("%v", err)
	}
	defer led.Close()

	envelopes, err := stream(ctx, pgoutput.NewSource(*sourceID, *lineage, conn), led, *idle, *sourceID, *lineage)
	if err != nil {
		fail("%v", err)
	}
	if len(envelopes) == 0 {
		// The same rule the rest of the tree follows: an empty file looks like
		// evidence and is not, and a verdict over nothing is not a verdict.
		fail("the stream carried no committed transactions")
	}

	w := os.Stdout
	if *out != "-" {
		f, err := os.Create(*out)
		if err != nil {
			fail("creating %s: %v", *out, err)
		}
		defer f.Close()
		w = f
	}
	if err := evidence.WriteNDJSON(w, envelopes); err != nil {
		fail("writing evidence: %v", err)
	}

	if !*quiet {
		changes := 0
		for _, e := range envelopes {
			changes += len(e.Changes)
		}
		fmt.Fprintf(os.Stderr, "streamed %d committed transaction(s), %d row change(s), decoded with pgoutput\n",
			len(envelopes), changes)
		reportRetention(ctx, *dsn, *slot)
	}
}

// stream runs the pipeline over the live source and returns this window's
// evidence, read back from the ledger.
//
// THE PIPELINE RATHER THAN A DRAIN LOOP, and that is what makes the slot
// advance. A first version read envelopes and wrote them to a file, never
// acknowledging anything -- so the replication slot never moved and every
// capture replayed the whole stream from the beginning. In the demo that meant
// beat 3 re-observed beat 2's 287 transactions and dropped its finding from
// HIGH to MEDIUM.
//
// Acknowledging is what advances the slot, and the rule for acknowledging is
// the pipeline's whole reason to exist: never past what the ledger durably
// holds. Hand-rolling that here would be reimplementing the one piece of this
// system that has a fault matrix.
func stream(ctx context.Context, src source.Source, led ledger.Ledger, idle time.Duration, sourceID, lineage string) ([]evidence.Envelope, error) {
	// The derived context is cancelled by the idle timer, so it cannot be used
	// to ask whether the CALLER gave up. Conflating the two is what made this
	// function discard every pipeline error: `ctx.Err() == nil` was false on
	// every normal exit, so the guard reduced to "report errors only if they
	// happen before the idle timeout", and a failed acknowledgement after the
	// timer was dropped in silence.
	parent := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Where this window starts: whatever the ledger already held before we
	// streamed anything. Taken before the run, because after it the answer has
	// moved. On a fresh ledger this is the zero position and the window is
	// everything; on the demo's shared ledger it is where the previous beat
	// stopped, which is what keeps beat 2 from re-reporting beat 1.
	start, _, err := led.Accepted(context.Background(), sourceID, lineage)
	if err != nil {
		return nil, fmt.Errorf("asking the ledger where this window starts: %w", err)
	}

	// The source underneath must be able to acknowledge, or the slot never
	// moves. This one is a real runtime question -- stream takes a
	// source.Source, and a source that cannot checkpoint is a legitimate thing
	// to hand it.
	ack, ok := src.(source.Checkpointer)
	if !ok {
		return nil, fmt.Errorf("this source cannot acknowledge, so the replication slot " +
			"would never advance and every capture would replay the whole stream")
	}
	watched := &idleSource{Source: src, ack: ack, idle: idle, cancel: cancel}

	err = pipeline.New(watched, led).Run(ctx)
	watched.wait(cancel) // stop the forwarder before returning

	switch {
	case err == nil:

	case errors.Is(err, source.ErrEndOfStream):
		// SAY SO. internal/source is explicit that this is deliberately still
		// an error, because for a live source a stream that ends is an outage
		// -- the server restarted, the backend was terminated -- and treating
		// it as a clean finish makes an outage look like "the data ran out".
		// This command has to finish, so it is not fatal here; it is also not
		// nothing, and a window that was cut short must not be reported as a
		// complete one.
		fmt.Fprintf(os.Stderr, "the replication stream ENDED before this window was quiet: %v\n", err)
		fmt.Fprintf(os.Stderr, "  the server closed the connection (a restart, or pg_terminate_backend).\n")
		fmt.Fprintf(os.Stderr, "  what follows is what arrived before that, not necessarily the whole window.\n")

	case watched.stoppedOnIdle() && errors.Is(err, context.Canceled):
		// Our own idle timer, which is how this command ends normally.

	case parent.Err() != nil:
		// The caller gave up -- ^C, or a deadline. Not our failure to report.

	default:
		return nil, fmt.Errorf("streaming: %w", err)
	}

	// This window, ASKED OF THE LEDGER rather than assembled from what passed
	// through the wrapper.
	//
	// The wrapper's list was what had been handed to the pipeline, which is not
	// the same set. The pipeline can receive a transaction and then fail to
	// accept it -- a cancelled context is the ordinary case -- so the list
	// named transactions the ledger had never been given, and the readback
	// reported "the ledger accepted X and does not hold it": a claim of
	// evidence loss in the one component whose reason to exist is that its
	// record can be trusted, produced by somebody pressing ^C.
	//
	// Moving the record after the hand-over narrowed that window and did not
	// close it, which is what CI found and a local run did not. Asking the
	// ledger closes it, because the question the caller actually has is what
	// the ledger holds for this window -- and that is what the verdict is
	// computed from and what the demo says out loud.
	//
	// It also settles duplicate delivery for free: a redelivered transaction is
	// one stored record, so it appears once here rather than twice.
	out, err := led.Since(context.Background(), sourceID, lineage, start, 0)
	if err != nil {
		return nil, fmt.Errorf("reading this window back from the ledger: %w", err)
	}
	return out, nil
}

// idleSource ends the stream once it has been quiet.
//
// It used to also remember what passed through, so the caller could ask the
// ledger for exactly those transactions. That was the wrong question: what
// passed through is not what was accepted. The caller asks the ledger for the
// window directly now.
//
// A live source never ends by itself, which is correct for a running deployment
// and wrong for a command that has to finish. The pipeline stops when the
// envelope channel closes, so closing it on silence is how a one-shot capture
// ends without pretending the database is finished.
type idleSource struct {
	source.Source
	ack    source.Checkpointer
	idle   time.Duration
	cancel context.CancelFunc

	mu    sync.Mutex
	idled bool
	done  chan struct{}
}

// A BUILD FAILURE, not a check.
//
// The runtime assertion in stream() looks like it guards this and does not: it
// asserts on the source being wrapped, which is always a *pgoutput.Source and
// always a Checkpointer, so it cannot fail. The type whose interface set can
// actually regress is this one -- embedding source.Source gives it the Source
// methods and NOT Checkpointer, the pipeline's type assertion then fails
// silently, nothing is ever acknowledged, and the slot never moves.
//
// That defect has already happened once: every capture replayed the whole
// stream from the beginning, and the demo's beat 3 re-observed beat 2's 287
// transactions and dropped its finding from HIGH to MEDIUM. Deleting
// Acknowledge below now stops the build instead.
var _ source.Checkpointer = (*idleSource)(nil)

// wait stops the forwarding goroutine and blocks until it has returned, so this
// command does not exit with a goroutine still holding the transport.
func (s *idleSource) wait(cancel context.CancelFunc) {
	cancel()
	s.mu.Lock()
	done := s.done
	s.mu.Unlock()
	if done != nil {
		<-done
	}
}

func (s *idleSource) stoppedOnIdle() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.idled
}

// Acknowledge forwards to the source underneath, which is what advances the
// replication slot. Embedding source.Source alone would have satisfied the
// Source interface and silently dropped this.
func (s *idleSource) Acknowledge(ctx context.Context, pos evidence.Position) error {
	return s.ack.Acknowledge(ctx, pos)
}

func (s *idleSource) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	in, errs := s.Source.Envelopes(ctx)
	out := make(chan evidence.Envelope)

	s.mu.Lock()
	s.done = make(chan struct{})
	done := s.done
	s.mu.Unlock()

	go func() {
		defer close(done)
		defer close(out)
		timer := time.NewTimer(s.idle)
		defer timer.Stop()

		for {
			select {
			case env, ok := <-in:
				if !ok {
					return
				}
				select {
				case out <- env:
				case <-ctx.Done():
					return
				}
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(s.idle)

			case <-timer.C:
				// Quiet long enough. Cancelling stops the transport too, so the
				// connection is not left waiting on a server that has nothing
				// to say. Recorded, because the cancellation it causes is
				// otherwise indistinguishable from a real failure.
				s.mu.Lock()
				s.idled = true
				s.mu.Unlock()
				s.cancel()
				return

			case <-ctx.Done():
				return
			}
		}
	}()

	return out, errs
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "quell-stream: "+format+"\n", args...)
	os.Exit(1)
}

// reportRetention says what this slot is costing the database.
//
// internal/retention has existed, tested, with NO PRODUCTION CALLER -- its only
// importer was its own live test. Meanwhile the hazard it measures is the one
// that gets a tool uninstalled: an unconsumed slot holds write-ahead log on the
// customer's primary, measured at 400 bytes to 315 MB across a single
// 150,000-row insert-and-delete cycle (#104).
//
// IT REPORTS AND DOES NOT JUDGE. retention.Assess needs a byte budget, and what
// that budget should be -- and what should happen at it -- is #88, an open
// decision with a real cost on both sides. An observation needs no threshold:
// "this slot is holding 41 MB, status reserved" is a fact, and a fact is what a
// DBA watching a new tool actually wants.
//
// Failing to observe is not failing to stream. The evidence is already written
// and acknowledged by the time this runs, so a broken observation must not turn
// a successful capture into an error.
func reportRetention(ctx context.Context, dsn, slot string) {
	mon, err := retention.Connect(ctx, dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "retention: could not look: %v\n", err)
		return
	}
	defer mon.Close(context.Background())

	obs, err := mon.Observe(ctx, slot)
	if err != nil {
		fmt.Fprintf(os.Stderr, "retention: could not look: %v\n", err)
		return
	}
	if !obs.Exists {
		fmt.Fprintf(os.Stderr, "retention: slot %s is gone\n", slot)
		return
	}

	// Three states, not two. "The server would not say" is not "there is no
	// cap": one is a fact about the server, the other about our reading of it,
	// and printing the second when we mean the first is an unconditional claim
	// with nothing behind it.
	//
	// "will never raise ... by itself" was also wider than the evidence.
	// PostgreSQL can invalidate a slot for reasons unrelated to volume --
	// insufficient wal_level, a recovery conflict on a standby, an idle-slot
	// timeout from 17 -- so this names the mechanism it can speak for.
	var capped string
	switch {
	case obs.ServerCapped:
		capped = "the server has a cap set"
	case obs.ServerCapUnknown:
		capped = "the server would not report whether max_slot_wal_keep_size is set, " +
			"so treat this slot as having no volume ceiling"
	default:
		capped = "no cap set (max_slot_wal_keep_size = -1), so no volume will make the " +
			"server raise unreserved or lost by itself"
	}
	fmt.Fprintf(os.Stderr, "retention: slot %s holds %s of write-ahead log, status %q; %s\n",
		obs.Slot, retention.HumanBytes(obs.HeldBytes), obs.Status, capped)
}

package main

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/ledger"
)

// The connector had no tests at all, which is why the guard written to prevent
// its one known defect could sit there unable to fail (#154). Everything here
// drives stream() against a scripted source: no database, no slot, no network.

// --- a source that can be scripted ------------------------------------------

type fakeSource struct {
	envs []evidence.Envelope
	err  error // sent on the error channel after the envelopes, if non-nil

	mu        sync.Mutex
	confirmed []evidence.Position
	ackErr    error
	closed    bool
}

func (f *fakeSource) ID() string { return "fake" }

func (f *fakeSource) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	out := make(chan evidence.Envelope)
	errs := make(chan error, 1)
	go func() {
		defer close(out)
		defer close(errs)
		for _, e := range f.envs {
			select {
			case out <- e:
			case <-ctx.Done():
				return
			}
		}
		if f.err != nil {
			errs <- f.err
		}
		// Then block until cancelled, like a live source that has gone quiet.
		<-ctx.Done()
	}()
	return out, errs
}

func (f *fakeSource) Acknowledge(ctx context.Context, pos evidence.Position) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ackErr != nil {
		return f.ackErr
	}
	f.confirmed = append(f.confirmed, pos)
	return nil
}

func (f *fakeSource) Close() error { f.closed = true; return nil }

func (f *fakeSource) acks() []evidence.Position {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]evidence.Position(nil), f.confirmed...)
}

func envAt(n uint64) evidence.Envelope {
	return evidence.Envelope{
		SchemaVersion:  evidence.SchemaVersion,
		SourceType:     evidence.SourcePostgreSQL,
		SourceID:       "s",
		Lineage:        "L",
		TransactionRef: fmt.Sprintf("%d", n),
		Begin:          evidence.Position{Ordinal: n, Raw: fmt.Sprintf("0/%X", n)},
		Commit:         evidence.Position{Ordinal: n, Raw: fmt.Sprintf("0/%X", n)},
		CommitTime:     evidence.NewTimestamp(time.Unix(int64(n), 0).UTC()),
		Changes: []evidence.Change{{
			Seq:       0,
			Schema:    "qw",
			Table:     "events",
			Operation: evidence.OpDelete,
			Key:       map[string]*string{"id": strptr(fmt.Sprintf("%d", n))},
		}},
	}
}

func strptr(s string) *string { return &s }

func newLedger(t *testing.T) ledger.Ledger {
	t.Helper()
	led, err := ledger.OpenFile(filepath.Join(t.TempDir(), "l.ndjson"))
	if err != nil {
		t.Fatalf("ledger: %v", err)
	}
	t.Cleanup(func() { led.Close() })
	return led
}

// --- the happy path, so the assertions below have a control ------------------

func TestStreamAcknowledgesWhatItAccepted(t *testing.T) {
	src := &fakeSource{envs: []evidence.Envelope{envAt(10), envAt(20), envAt(30)}}
	got, err := stream(context.Background(), src, newLedger(t), 150*time.Millisecond, "s", "L")
	if err != nil {
		t.Fatalf("stream: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("returned %d envelopes, want 3", len(got))
	}
	acks := src.acks()
	if len(acks) == 0 {
		t.Fatal("nothing was acknowledged, so the replication slot would never advance")
	}
	if last := acks[len(acks)-1]; last.Ordinal != 30 {
		t.Errorf("last acknowledgement was %s, want the last transaction 0/1E", last.Raw)
	}
}

// THE ONE THAT COULD NOT FAIL BEFORE.
//
// The guard in stream() asserts on the source being wrapped, which is always a
// Checkpointer, so deleting idleSource.Acknowledge left it passing and the whole
// suite green. There is now a compile-time assertion, which makes that deletion
// a build failure -- and this test, which fails on the observable consequence
// if the forwarding is ever broken some other way.
func TestTheWrapperCarriesAcknowledgementThrough(t *testing.T) {
	src := &fakeSource{envs: []evidence.Envelope{envAt(10)}}
	if _, err := stream(context.Background(), src, newLedger(t), 150*time.Millisecond, "s", "L"); err != nil {
		t.Fatalf("stream: %v", err)
	}
	if len(src.acks()) == 0 {
		t.Fatal("the wrapper did not forward the acknowledgement: the slot never advances " +
			"and every capture replays the whole stream from the beginning")
	}
}

// A source that genuinely cannot checkpoint is refused rather than run blind.
func TestASourceThatCannotAcknowledgeIsRefused(t *testing.T) {
	_, err := stream(context.Background(), plainSource{}, newLedger(t), 50*time.Millisecond, "s", "L")
	if err == nil {
		t.Fatal("a source that cannot acknowledge was accepted; the slot would never advance")
	}
	if !strings.Contains(err.Error(), "cannot acknowledge") {
		t.Errorf("refused for the wrong reason: %v", err)
	}
}

type plainSource struct{}

func (plainSource) ID() string { return "plain" }
func (plainSource) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	out := make(chan evidence.Envelope)
	errs := make(chan error)
	close(out)
	close(errs)
	return out, errs
}
func (plainSource) Close() error { return nil }

// AN ACKNOWLEDGEMENT THAT FAILS AFTER THE IDLE TIMER MUST NOT BE DISCARDED.
//
// The guard was `ctx.Err() == nil` against the context the idle timer itself
// cancels, so on every normal exit it was false and every pipeline error was
// dropped. The connector then printed "streamed N committed transaction(s)"
// and exited 0 with a slot that had not moved.
func TestAFailedAcknowledgementIsReportedNotSwallowed(t *testing.T) {
	src := &fakeSource{
		envs:   []evidence.Envelope{envAt(10)},
		ackErr: errors.New("sending a standby status update: broken pipe"),
	}
	_, err := stream(context.Background(), src, newLedger(t), 100*time.Millisecond, "s", "L")
	if err == nil {
		t.Fatal("a failed acknowledgement was reported as success: the slot did not advance, " +
			"nothing said so, and the next window will re-observe this one")
	}
	if !strings.Contains(err.Error(), "broken pipe") {
		t.Errorf("the reported error lost the cause: %v", err)
	}
}

// The idle timeout is how this command ends normally, and must not look like a
// failure. This is the negative control for the test above: without it, the
// obvious fix (report everything) breaks every ordinary run.
func TestTheIdleTimeoutIsNotAnError(t *testing.T) {
	src := &fakeSource{envs: []evidence.Envelope{envAt(10)}}
	got, err := stream(context.Background(), src, newLedger(t), 100*time.Millisecond, "s", "L")
	if err != nil {
		t.Fatalf("a quiet database was reported as a failure: %v", err)
	}
	if len(got) != 1 {
		t.Errorf("returned %d envelopes, want 1", len(got))
	}
}

// A caller that gives up is not this function's failure to report.
func TestCallerCancellationIsNotReportedAsAStreamingFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	src := &fakeSource{envs: []evidence.Envelope{envAt(10)}}

	go func() {
		time.Sleep(80 * time.Millisecond)
		cancel()
	}()
	// An idle timeout long enough that cancellation wins the race.
	if _, err := stream(ctx, src, newLedger(t), 10*time.Second, "s", "L"); err != nil {
		t.Fatalf("^C was reported as a streaming failure: %v", err)
	}
}

// ON CANCELLATION, DO NOT ACCUSE THE LEDGER — AND RETURN EXACTLY WHAT IT HOLDS.
//
// The window used to be assembled from what the wrapper had handed to the
// pipeline, which is not the same set: the pipeline can receive a transaction
// and then fail to accept it, and a cancelled context is the ordinary way that
// happens. The readback then reported
//
//	the ledger accepted s:L:000000000000008c and does not hold it
//
// which is a claim of evidence loss in the one component whose reason to exist
// is that its record can be trusted, produced by somebody pressing ^C.
//
// TWENTY ITERATIONS, because the first version of this test passed locally and
// failed in CI. It was asserting a timing rather than a property: recording the
// transaction after the hand-over narrowed the window without closing it. The
// property now holds for every interleaving, so repeating it is a check on the
// claim rather than a hope about the scheduler.
func TestCancellationReturnsExactlyWhatTheLedgerHolds(t *testing.T) {
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithCancel(context.Background())

		var envs []evidence.Envelope
		for n := 1; n <= 200; n++ {
			envs = append(envs, envAt(uint64(n*10)))
		}
		src := &fakeSource{envs: envs}
		led := newLedger(t)

		go func() {
			time.Sleep(time.Duration(i%5+1) * time.Millisecond)
			cancel()
		}()
		got, err := stream(ctx, src, led, 10*time.Second, "s", "L")
		if err != nil {
			if strings.Contains(err.Error(), "does not hold it") {
				t.Fatalf("iteration %d: an interrupt was reported as ledger corruption: %v", i, err)
			}
			t.Fatalf("iteration %d: %v", i, err)
		}

		// Every transaction returned is one the ledger actually holds.
		for _, e := range got {
			if _, ok, err := led.Get(context.Background(), e.LogicalID()); err != nil || !ok {
				t.Fatalf("iteration %d: returned %s, which the ledger does not hold (ok=%v err=%v)",
					i, e.LogicalID(), ok, err)
			}
		}
	}
}

// wait() stops the forwarding goroutine before stream returns.
//
// It no longer guards the window — that comes from the ledger now — but a
// command that exits with a goroutine still holding the transport is its own
// small defect, and this is the only thing that closes it.
func TestWaitReturnsOnlyAfterTheForwarderHasStopped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	var envs []evidence.Envelope
	for i := 1; i <= 50; i++ {
		envs = append(envs, envAt(uint64(i*10)))
	}
	src := &fakeSource{envs: envs}
	s := &idleSource{Source: src, ack: src, idle: time.Hour, cancel: cancel}

	out, _ := s.Envelopes(ctx)
	<-out // let the forwarder get going

	s.wait(cancel)

	// The goroutine has returned, so its channel is closed and nothing can be
	// appended after this point. A wait that did not wait would leave this open.
	s.mu.Lock()
	done := s.done
	s.mu.Unlock()
	select {
	case <-done:
	default:
		t.Fatal("wait returned while the forwarding goroutine was still running; " +
			"the window read after it can be short of a transaction the ledger holds")
	}

}

// TWO BEATS, ONE LEDGER: the second window is the second beat, not both.
//
// scripts/demo.sh passes the same -ledger to every beat, so the window boundary
// is what keeps beat 2 from re-reporting beat 1's traffic. Get it wrong and the
// demo's central claim inverts: beat 2 is supposed to be SILENT, and a window
// carrying beat 1's deletions as well could raise a finding on ordinary work in
// front of an audience.
//
// Every other test here uses a fresh ledger, where the start position is zero
// and this boundary is never exercised.
func TestASecondWindowOnTheSameLedgerCarriesOnlyTheSecondWindow(t *testing.T) {
	led := newLedger(t)

	first := &fakeSource{envs: []evidence.Envelope{envAt(10), envAt(20)}}
	got1, err := stream(context.Background(), first, led, 120*time.Millisecond, "s", "L")
	if err != nil {
		t.Fatalf("first window: %v", err)
	}
	if len(got1) != 2 {
		t.Fatalf("first window returned %d, want 2", len(got1))
	}

	second := &fakeSource{envs: []evidence.Envelope{envAt(30), envAt(40), envAt(50)}}
	got2, err := stream(context.Background(), second, led, 120*time.Millisecond, "s", "L")
	if err != nil {
		t.Fatalf("second window: %v", err)
	}
	if len(got2) != 3 {
		t.Fatalf("second window returned %d transactions, want 3 — it is carrying the first "+
			"window's traffic as well, so a beat that should be silent is judged on somebody "+
			"else's deletions", len(got2))
	}
	for _, e := range got2 {
		if e.Commit.Ordinal <= 20 {
			t.Errorf("the second window contains %s, which belongs to the first", e.Commit.Raw)
		}
	}
}

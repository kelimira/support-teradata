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
	got, err := stream(context.Background(), src, newLedger(t), 150*time.Millisecond)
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
	if _, err := stream(context.Background(), src, newLedger(t), 150*time.Millisecond); err != nil {
		t.Fatalf("stream: %v", err)
	}
	if len(src.acks()) == 0 {
		t.Fatal("the wrapper did not forward the acknowledgement: the slot never advances " +
			"and every capture replays the whole stream from the beginning")
	}
}

// A source that genuinely cannot checkpoint is refused rather than run blind.
func TestASourceThatCannotAcknowledgeIsRefused(t *testing.T) {
	_, err := stream(context.Background(), plainSource{}, newLedger(t), 50*time.Millisecond)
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
	_, err := stream(context.Background(), src, newLedger(t), 100*time.Millisecond)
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
	got, err := stream(context.Background(), src, newLedger(t), 100*time.Millisecond)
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
	if _, err := stream(ctx, src, newLedger(t), 10*time.Second); err != nil {
		t.Fatalf("^C was reported as a streaming failure: %v", err)
	}
}

// ON CANCELLATION, DO NOT ACCUSE THE LEDGER.
//
// A transaction was recorded as handed over BEFORE the hand-over, so an
// interrupt between the two produced "the ledger accepted X and does not hold
// it" -- a claim of evidence loss in the one component whose reason to exist is
// that its record can be trusted. The real event was somebody pressing ^C.
func TestCancellationDoesNotClaimTheLedgerLostSomething(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	// Many envelopes, so cancellation lands mid-stream rather than after it.
	var envs []evidence.Envelope
	for i := 1; i <= 200; i++ {
		envs = append(envs, envAt(uint64(i*10)))
	}
	src := &fakeSource{envs: envs}

	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	_, err := stream(ctx, src, newLedger(t), 10*time.Second)
	if err != nil && strings.Contains(err.Error(), "does not hold it") {
		t.Fatalf("an interrupt was reported as ledger corruption: %v", err)
	}
}

// wait() is what makes the window COMPLETE, which is a different property from
// the mutex around it.
//
// The mutex removes the data race; without it `-race` reports a read of
// accepted against the forwarder's append. It does not make the window whole:
// the pipeline can have accepted a transaction that the forwarder has not
// recorded yet, and reading then produces an NDJSON window that is silently
// short of a transaction the ledger holds — evidence dropped with nothing
// surfaced, which is the one thing invariant 6 forbids.
//
// The mechanism is asserted here directly. What is NOT covered by a
// deterministic test is the call site — that stream() actually calls wait()
// before reading — because provoking the interleaving needs a seam between the
// pipeline's accept and the forwarder's append that does not exist. Stated
// rather than implied.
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

	before := len(s.window())
	time.Sleep(50 * time.Millisecond)
	if after := len(s.window()); after != before {
		t.Errorf("the window grew from %d to %d after wait returned, so the forwarder "+
			"was still live", before, after)
	}
}

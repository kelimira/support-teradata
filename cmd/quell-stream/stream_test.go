package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/retention"
	qsignal "github.com/elastio/database-monitoring-agent/internal/signal"
	"github.com/elastio/database-monitoring-agent/internal/source"
	"github.com/elastio/database-monitoring-agent/internal/supervisor"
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
			// A source that FAILS closes, rather than lingering. Modelling it
			// as "send the error and then wait" made the idle timer win the
			// race every time: the pipeline never saw the failure, the
			// supervisor saw a cancelled context, and a test written to prove
			// reconnection recorded exactly one connection.
			errs <- f.err
			return
		}
		// Otherwise block until cancelled, like a live source that has gone quiet.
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

// onceFrom hands the supervisor a source it already has.
//
// MaxAttempts is 1 at every call site here, so a failure is reported rather
// than retried: these tests are about what stream does with one run, and a
// supervisor that reconnected would replay the same fixture and change the
// counts. Reconnection has its own test below, and a live one in
// internal/replication.
func onceFrom(src source.Source) supervisor.Connect {
	return func(context.Context) (source.Source, error) { return src, nil }
}

// HOW LONG THE IDLE TIMEOUT IS, IN EACH TEST, IS LOAD-BEARING.
//
// stream ends either because something failed or because the database went
// quiet, and the idle timer decides the second. When a test's SUBJECT is a
// failure, the timer is irrelevant and must be long enough never to intervene:
// a timer that fires first cancels the context, and a cancelled context is a
// clean stop, so the failure under test is reported as success.
//
// That is not hypothetical. `TestAFailedAcknowledgementIsReportedNotSwallowed`
// ran at 100ms and passed here 50 times, including under -race, then failed in
// CI — where -race plus a slower disk let the timer beat the ledger's fsync.
//
//	a failed acknowledgement was reported as success: the slot did not advance,
//	nothing said so, and the next window will re-observe this one
//
// So: failure-terminated tests use idleNever, and tests whose subject IS the
// timer use idleSoon — long enough that the work always finishes first, since
// the timer firing early would truncate the window instead.
const (
	idleNever = 10 * time.Second
	idleSoon  = time.Second
)

// --- the happy path, so the assertions below have a control ------------------

func TestStreamAcknowledgesWhatItAccepted(t *testing.T) {
	src := &fakeSource{envs: []evidence.Envelope{envAt(10), envAt(20), envAt(30)}}
	got, err := stream(context.Background(), onceFrom(src), newLedger(t), idleSoon, "s", "L", 1)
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
	if _, err := stream(context.Background(), onceFrom(src), newLedger(t), idleSoon, "s", "L", 1); err != nil {
		t.Fatalf("stream: %v", err)
	}
	if len(src.acks()) == 0 {
		t.Fatal("the wrapper did not forward the acknowledgement: the slot never advances " +
			"and every capture replays the whole stream from the beginning")
	}
}

// A source that genuinely cannot checkpoint is refused rather than run blind.
func TestASourceThatCannotAcknowledgeIsRefused(t *testing.T) {
	_, err := stream(context.Background(), onceFrom(plainSource{}), newLedger(t), idleNever, "s", "L", 1)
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
	_, err := stream(context.Background(), onceFrom(src), newLedger(t), idleNever, "s", "L", 1)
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
	got, err := stream(context.Background(), onceFrom(src), newLedger(t), idleSoon, "s", "L", 1)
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
	if _, err := stream(ctx, onceFrom(src), newLedger(t), 10*time.Second, "s", "L", 1); err != nil {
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
	carried := 0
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
		got, err := stream(ctx, onceFrom(src), led, 10*time.Second, "s", "L", 1)
		if err != nil {
			if strings.Contains(err.Error(), "does not hold it") {
				t.Fatalf("iteration %d: an interrupt was reported as ledger corruption: %v", i, err)
			}
			// A cancel that lands before the first COMMIT is a legitimate
			// outcome of this race, not a defect: stream() reports an empty
			// capture as an error by design, and on a loaded machine 1ms is
			// enough for the cancel to win. Counting it as a failure is the
			// same mistake the header describes -- asserting a timing rather
			// than the property -- which is why CI failed here at iteration 5
			// and then, on a rerun of the identical commit, at iteration 10.
			if strings.Contains(err.Error(), "carried no committed transactions") {
				continue
			}
			t.Fatalf("iteration %d: %v", i, err)
		}
		if len(got) > 0 {
			carried++
		}

		// Every transaction returned is one the ledger actually holds.
		for _, e := range got {
			if _, ok, err := led.Get(context.Background(), e.LogicalID()); err != nil || !ok {
				t.Fatalf("iteration %d: returned %s, which the ledger does not hold (ok=%v err=%v)",
					i, e.LogicalID(), ok, err)
			}
		}
	}

	// The positive control, and the reason the tolerance above cannot make this
	// test vacuous. Every iteration cancelling early would satisfy the loop
	// while proving nothing about what a cancelled stream returns.
	if carried == 0 {
		t.Fatal("no iteration captured a single transaction, so the ledger-consistency " +
			"check above never ran on anything and this test proved nothing")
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
	got1, err := stream(context.Background(), onceFrom(first), led, idleSoon, "s", "L", 1)
	if err != nil {
		t.Fatalf("first window: %v", err)
	}
	if len(got1) != 2 {
		t.Fatalf("first window returned %d, want 2", len(got1))
	}

	second := &fakeSource{envs: []evidence.Envelope{envAt(30), envAt(40), envAt(50)}}
	got2, err := stream(context.Background(), onceFrom(second), led, idleSoon, "s", "L", 1)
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

// A DATABASE THAT DROPS THE CONNECTION MUST NOT END MONITORING.
//
// Measured before this wiring existed: one `docker restart` produced
//
//	PIPELINE ERROR: source rs: receive: receive message failed: unexpected EOF
//
// and the process exited. Correctly loud, and terminal — a restart, a failover,
// a pg_terminate_backend or a network blip ended detection until a human went
// looking. Meanwhile the abandoned slot keeps its write-ahead log on the
// customer's primary: one measured cycle took a slot from 400 bytes to 315 MB.
//
// internal/supervisor was built for exactly this and had zero production
// callers (#104).
func TestATransportFailureIsReconnectedRatherThanFatal(t *testing.T) {
	var attempts int32

	// The first connection dies mid-stream after one transaction. The second
	// carries the rest.
	connect := func(context.Context) (source.Source, error) {
		switch atomic.AddInt32(&attempts, 1) {
		case 1:
			return &fakeSource{
				envs: []evidence.Envelope{envAt(10)},
				err:  errors.New("receive message failed: unexpected EOF"),
			}, nil
		default:
			return &fakeSource{envs: []evidence.Envelope{envAt(10), envAt(20), envAt(30)}}, nil
		}
	}

	led := newLedger(t)
	got, err := stream(context.Background(), connect, led, idleSoon, "s", "L", 5)
	if err != nil {
		t.Fatalf("a dropped connection was fatal: %v", err)
	}
	if n := atomic.LoadInt32(&attempts); n < 2 {
		t.Fatalf("connected %d time(s); a stream that died was not retried, so one restart "+
			"ends monitoring and the slot grows untouched", n)
	}
	if len(got) != 3 {
		t.Fatalf("the window holds %d transactions, want 3 — the reconnect did not "+
			"finish what the first attempt started", len(got))
	}

	// And the redelivered transaction is held once, not twice. A reconnect
	// resumes from the position the ledger vouches for, so everything after it
	// arrives again; that is recoverable only because the ledger recognises it.
	seen := map[string]bool{}
	for _, e := range got {
		if seen[e.LogicalID()] {
			t.Errorf("%s appears twice in one window", e.LogicalID())
		}
		seen[e.LogicalID()] = true
	}
}

// Reconnecting for ever is not the answer for a command that has to finish.
// A database that is simply down should be reported, not waited on.
func TestAConnectionThatNeverSucceedsGivesUpAndSaysSo(t *testing.T) {
	boom := errors.New("connection refused")
	var attempts int32
	connect := func(context.Context) (source.Source, error) {
		atomic.AddInt32(&attempts, 1)
		return nil, boom
	}

	_, err := stream(context.Background(), connect, newLedger(t), idleNever, "s", "L", 3)
	if err == nil {
		t.Fatal("a database that never answered was reported as a successful capture")
	}
	if !strings.Contains(err.Error(), "connection refused") {
		t.Errorf("the reported error lost the cause: %v", err)
	}
	if n := atomic.LoadInt32(&attempts); n != 3 {
		t.Errorf("connected %d time(s), expected 3 — the attempt limit is not being honoured", n)
	}
}

// --- what the connector SAYS (#170) -----------------------------------------
//
// Five mutations survived the whole suite here, live tests included, because
// nothing drove main() and neither reporter had a test. They are not cosmetic:
// each one restores a sentence that is wrong about the customer's database.

func TestTheRetentionLineDistinguishesTheThreeCapStates(t *testing.T) {
	base := retention.Observation{
		Slot: "s", Exists: true, Status: "reserved", HeldBytes: 1 << 20,
	}

	capped := base
	capped.ServerCapped = true

	unknown := base
	unknown.ServerCapUnknown = true

	uncapped := base

	got := map[string]string{
		"capped":   retentionLine(capped, "s"),
		"unknown":  retentionLine(unknown, "s"),
		"uncapped": retentionLine(uncapped, "s"),
	}

	// THE ONE THAT MATTERS. An unknown cap must not print the uncapped
	// sentence, which asserts a value the server declined to give.
	if strings.Contains(got["unknown"], "max_slot_wal_keep_size = -1") {
		t.Errorf("an unknown cap prints the uncapped claim as fact:\n  %s", got["unknown"])
	}
	if !strings.Contains(got["unknown"], "would not report") {
		t.Errorf("an unknown cap does not say the server declined to answer:\n  %s", got["unknown"])
	}
	if !strings.Contains(got["uncapped"], "max_slot_wal_keep_size = -1") {
		t.Errorf("an uncapped server no longer states the fact it has:\n  %s", got["uncapped"])
	}
	if !strings.Contains(got["capped"], "has a cap set") {
		t.Errorf("a capped server is not reported as capped:\n  %s", got["capped"])
	}
	for a := range got {
		for b := range got {
			if a < b && got[a] == got[b] {
				t.Errorf("%q and %q print the same sentence; they are different facts", a, b)
			}
		}
	}
}

// A VANISHED SLOT IS NOT A QUIET ONE.
//
// Dropping this case reports a slot that is GONE as one holding 0 bytes with an
// empty status — which reads as healthy, on the one event that means monitoring
// has stopped entirely.
func TestAVanishedSlotIsReportedAsGone(t *testing.T) {
	line := retentionLine(retention.Observation{Slot: "s", Exists: false}, "s")
	if !strings.Contains(line, "is gone") {
		t.Fatalf("a slot that does not exist is reported as %q", line)
	}
	if strings.Contains(line, "holds") {
		t.Errorf("a vanished slot is described as holding something: %q", line)
	}
}

// A RECONNECT MUST BE VISIBLE, which is #104's own claim.
//
// The live test asserts that a reconnect happened; nothing asserted that
// anything was said about it, so making the reporter a no-op survived. A
// consumer that quietly reconnects in a loop looks identical to one that is
// working.
func TestASupervisionEventIsReported(t *testing.T) {
	lines := supervisionLines(supervisor.Event{
		Attempt: 2,
		Err:     errors.New("receive message failed: unexpected EOF"),
		Ran:     1704 * time.Millisecond,
		Backoff: 2 * time.Second,
	})
	if len(lines) == 0 {
		t.Fatal("a failed attempt with a reconnect pending printed nothing at all")
	}
	joined := strings.Join(lines, "\n")
	for _, want := range []string{"unexpected EOF", "attempt 2", "reconnecting in 2s", "write-ahead log"} {
		if !strings.Contains(joined, want) {
			t.Errorf("the report does not mention %q:\n%s", want, joined)
		}
	}

	// A clean end says nothing — that is not a failure and must not read as one.
	if l := supervisionLines(supervisor.Event{Attempt: 1}); len(l) != 0 {
		t.Errorf("a clean end printed %v", l)
	}

	// The final attempt has no backoff, so it must not promise a reconnect.
	last := strings.Join(supervisionLines(supervisor.Event{
		Attempt: 5, Err: errors.New("connection refused"), Ran: time.Second,
	}), "\n")
	if last == "" {
		t.Fatal("the last attempt before giving up printed nothing")
	}
	if strings.Contains(last, "reconnecting") {
		t.Errorf("an attempt with no backoff promises a reconnect that is not coming:\n%s", last)
	}
}

// AN EMPTY WINDOW IS NOT A CAPTURE.
//
// The refusal lived in main(), where no test could reach it, so deleting it
// survived a mutation run against the entire suite — and the connector would
// have written an empty NDJSON file and exited 0. An empty file looks like
// evidence and is not.
func TestAWindowWithNoTransactionsIsRefused(t *testing.T) {
	src := &fakeSource{} // connects, streams nothing, goes quiet
	_, err := stream(context.Background(), onceFrom(src), newLedger(t), idleSoon, "s", "L", 1)
	if err == nil {
		t.Fatal("a window with no committed transactions was reported as a capture; " +
			"the connector would write an empty file and exit 0")
	}
	if !strings.Contains(err.Error(), "no committed transactions") {
		t.Errorf("refused for the wrong reason: %v", err)
	}
}

// A LOST SLOT IS A HOLE IN THE RECORD, NOT A STATUS WORD.
//
// Greg confirmed Quell is a monitor: an operator acts on an alert, so silence has
// to mean nothing happened. When the server reports wal_status=lost it has already
// discarded log this slot required, and whatever committed in that range was never
// read and cannot be re-read. Reporting that as `status "lost"` inside a sentence
// about megabytes buries the one fact that makes silence untrustworthy.
func TestALostSlotIsReportedAsACoverageGap(t *testing.T) {
	line := retentionLine(retention.Observation{
		Slot: "s", Exists: true, Status: "lost", HeldBytes: 1 << 20,
	}, "s")

	if !strings.Contains(line, "COVERAGE GAP") {
		t.Fatalf("a lost slot is not reported as a coverage gap: %q", line)
	}
	if !strings.Contains(line, "cannot be re-read") {
		t.Errorf("the line does not say the loss is unrecoverable: %q", line)
	}
	if !strings.Contains(line, "not evidence that nothing happened") {
		t.Errorf("the line does not say silence is untrustworthy after this: %q", line)
	}
	if strings.Contains(line, "holds") {
		t.Errorf("a lost slot is described by what it is holding, which is the wrong subject: %q", line)
	}
}

// A vanished slot is the same class of loss and must read the same way: the
// position went with it, so nothing since the last acknowledgement is reachable.
func TestAVanishedSlotIsAlsoACoverageGap(t *testing.T) {
	line := retentionLine(retention.Observation{Slot: "s", Exists: false}, "s")
	if !strings.Contains(line, "COVERAGE GAP") {
		t.Errorf("a vanished slot is not reported as a coverage gap: %q", line)
	}
	if !strings.Contains(line, "not evidence that nothing happened") {
		t.Errorf("the line does not say silence is untrustworthy after this: %q", line)
	}
}

// The ordinary path must not acquire the alarm. A slot doing its job is a cost
// report, and a coverage gap that fires on healthy slots is noise that trains an
// operator to ignore the one that matters.
func TestAHealthySlotIsNotACoverageGap(t *testing.T) {
	for _, st := range []string{"reserved", "extended", "unreserved"} {
		line := retentionLine(retention.Observation{
			Slot: "s", Exists: true, Status: st, HeldBytes: 1 << 20, ServerCapped: true,
		}, "s")
		if strings.Contains(line, "COVERAGE GAP") {
			t.Errorf("status %q reported as a coverage gap: %q", st, line)
		}
		if !strings.Contains(line, "holds") {
			t.Errorf("status %q lost its cost report: %q", st, line)
		}
	}
}

// A coverage gap reaches the platform as a signal, not only a terminal. Lost
// and vanished both produce one -- INFO, confidence 1 because the server said
// it, correlated to the source -- and a healthy slot removes a stale one,
// because absence is the signal and a file left over from last time would be
// read as current.
func TestACoverageGapBecomesAPlatformSignal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gap.json")
	for _, obs := range []retention.Observation{
		{Slot: "s", Exists: false},
		{Slot: "s", Exists: true, Status: "lost", HeldBytes: 1 << 20},
	} {
		f, ok := gapFinding(obs, "s", "db", "1", time.Unix(0, 0), "0/200")
		if !ok {
			t.Fatalf("%+v produced no gap finding", obs)
		}
		s, ok := qsignal.FromFinding(f)
		if !ok {
			t.Fatalf("%+v: the gap finding produced no signal", obs)
		}
		if s.DetectorID != "quell.coverage_gap" || s.Severity != "INFO" || s.Confidence != 1 || s.CorrelationKey != "db" || s.EventRef == "" {
			t.Errorf("%+v: signal is %s/%s/%.0f/%s/%q", obs, s.DetectorID, s.Severity, s.Confidence, s.CorrelationKey, s.EventRef)
		}
		if !strings.Contains(s.Explanation, "not evidence that nothing happened") {
			t.Errorf("%+v: the signal does not say silence is untrustworthy: %q", obs, s.Explanation)
		}
		if err := qsignal.Write(path, &s); err != nil {
			t.Fatal(err)
		}
		if b, err := os.ReadFile(path); err != nil || !strings.Contains(string(b), `"quell.coverage_gap"`) {
			t.Errorf("%+v: signal file not written: %v\n%s", obs, err, b)
		}
	}
	if _, ok := gapFinding(retention.Observation{Slot: "s", Exists: true, Status: "reserved"}, "s", "db", "1", time.Unix(0, 0), "0/200"); ok {
		t.Error("a healthy slot produced a gap finding")
	}
	if err := qsignal.Write(path, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Error("a healthy slot left last time's gap signal standing")
	}
}

// A coverage gap is an OBSERVATION with an identity of its own. Two gaps on
// one source used to share one id and carry no time, so a new blind period
// after recovery could be deduplicated into an old one and placed nowhere on
// a timeline. Now the slot, the reason, the moment of observation and the
// last acknowledged position are all part of the identity and all travel to
// the platform -- explicitly, not borrowed from a commit time a gap does not
// have. Each observation is its own event; grouping them into episodes is the
// platform's correlation, as it is for every other finding.
func TestCoverageGapsAreDistinctTimedObservations(t *testing.T) {
	t0 := time.Date(2026, 9, 2, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	missingA := retention.Observation{Slot: "slot-a", Exists: false}
	lostB := retention.Observation{Slot: "slot-b", Exists: true, Status: "lost", ConfirmedFlushLSN: 0x1_0000_1009}

	a, _ := gapFinding(missingA, "slot-a", "db", "1", t0, "0/200")
	b, _ := gapFinding(lostB, "slot-b", "db", "1", t0, "0/200")
	later, _ := gapFinding(missingA, "slot-a", "db", "1", t1, "0/200")
	same, _ := gapFinding(missingA, "slot-a", "db", "1", t0, "0/200")

	if a.FindingID == b.FindingID {
		t.Errorf("a missing slot-a and a lost slot-b share id %s", a.FindingID)
	}
	if a.FindingID == later.FindingID {
		t.Errorf("the same gap observed an hour later shares id %s: a new blind period would be deduplicated into the old one", a.FindingID)
	}
	if a.FindingID != same.FindingID {
		t.Errorf("the same observation produced two ids, %s and %s", a.FindingID, same.FindingID)
	}

	s, ok := qsignal.FromFinding(b)
	if !ok || s.Coverage == nil {
		t.Fatalf("the lost-slot gap reached the platform without its coverage record: %+v", s)
	}
	if s.Coverage.Slot != "slot-b" || s.Coverage.Reason != "lost" || s.Coverage.ObservedAt != "2026-09-02T10:00:00Z" {
		t.Errorf("coverage record is %+v", *s.Coverage)
	}
	if s.CommitTime != "" {
		t.Errorf("a gap has no commit; commit_time %q was borrowed for the observation", s.CommitTime)
	}
}

// THE BOUNDARY IS THE LEDGER'S, NOT THE SERVER'S. Quell writes its ledger
// before it acknowledges, so PostgreSQL's confirmed_flush_lsn can trail what
// Quell durably holds -- the state the ledger exists to allow -- and it was
// published as "nothing after this was observed", which is false in exactly
// that state. A vanished slot takes the server's position with it; the ledger
// keeps Quell's. Both cases from the review, pinned.
func TestTheGapBoundaryIsWhatTheLedgerHoldsNotWhatTheServerConfirmed(t *testing.T) {
	t0 := time.Date(2026, 9, 2, 10, 0, 0, 0, time.UTC)

	// Lost slot: the server had confirmed 0/100; the ledger holds through 0/200.
	lost := retention.Observation{Slot: "s", Exists: true, Status: "lost", ConfirmedFlushLSN: 0x100}
	f, ok := gapFinding(lost, "s", "db", "1", t0, "0/200")
	if !ok {
		t.Fatal("no gap finding for a lost slot")
	}
	if f.Coverage.LastAccepted != "0/200" || f.Coverage.ServerConfirmed != "0/100" {
		t.Errorf("lost slot: boundary %q, server %q; want the ledger's 0/200 as the boundary and the server's 0/100 beside it",
			f.Coverage.LastAccepted, f.Coverage.ServerConfirmed)
	}
	if d := f.Checks[0].Detail; !strings.Contains(d, "through 0/200") || strings.Contains(d, "after 0/100") {
		t.Errorf("the check claims the server's position as the boundary: %q", d)
	}

	// Missing slot: the server has nothing to say; the ledger still does.
	missing := retention.Observation{Slot: "s", Exists: false}
	f, _ = gapFinding(missing, "s", "db", "1", t0, "0/200")
	if f.Coverage.LastAccepted != "0/200" || f.Coverage.ServerConfirmed != "" {
		t.Errorf("missing slot: boundary %q, server %q; want the ledger's 0/200 and no server position",
			f.Coverage.LastAccepted, f.Coverage.ServerConfirmed)
	}

	// No evidence at all: say so, rather than an empty field that reads as "from the start".
	f, _ = gapFinding(missing, "s", "db", "1", t0, "")
	if f.Coverage.LastAccepted != "" || !strings.Contains(f.Checks[0].Detail, "no boundary can be stated") {
		t.Errorf("an empty ledger did not say so: %+v %q", f.Coverage, f.Checks[0].Detail)
	}

	// And the position really comes from a ledger: a file holding one accepted
	// transaction for the source reports its commit position; the wrong
	// lineage reports nothing.
	led, err := ledger.OpenFile(filepath.Join(t.TempDir(), "capture.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer led.Close()
	ts, _ := evidence.NewTimestampFromLayout("2026-09-02T10:00:00.000000Z")
	one := "1"
	e := evidence.Envelope{
		SchemaVersion: evidence.SchemaVersion, SourceID: "db", SourceType: evidence.SourcePostgreSQL,
		Lineage: "1", TransactionRef: "7",
		Begin: evidence.Position{Raw: "0/100", Ordinal: 0x100}, Commit: evidence.Position{Raw: "0/200", Ordinal: 0x200},
		CommitTime: ts,
		Changes: []evidence.Change{{Seq: 0, Operation: evidence.OpDelete, Schema: "public", Table: "orders",
			Key: map[string]*string{"id": &one}, Old: map[string]*string{"id": &one}}},
	}
	if _, err := led.Accept(context.Background(), e); err != nil {
		t.Fatalf("accepting a valid envelope: %v", err)
	}
	if got := lastAccepted(context.Background(), led, "db", "1"); got != "0/200" {
		t.Errorf("the ledger holds 0/200 and reported %q", got)
	}
	if got := lastAccepted(context.Background(), led, "db", "2"); got != "" {
		t.Errorf("a lineage the ledger has never seen reported %q", got)
	}
}

// THE SERIALIZED SIGNAL is what the platform reads, so it is what is pinned:
// the boundary says which lineage it belongs to -- a position means nothing
// outside one, and failover can reissue it on a new history -- and the
// headline sentence tells the same story as the structured check. It had
// still been the terminal's server-based wording, saying the discarded range
// "was never read" beside a check saying the ledger holds it.
func TestTheCoverageSignalNamesItsLineageAndTellsOneStory(t *testing.T) {
	t0 := time.Date(2026, 9, 2, 10, 0, 0, 0, time.UTC)
	lost := retention.Observation{Slot: "s", Exists: true, Status: "lost", ConfirmedFlushLSN: 0x100}

	f, _ := gapFinding(lost, "s", "db", "1", t0, "0/200")
	sg, _ := qsignal.FromFinding(f)
	b, err := json.Marshal(sg)
	if err != nil {
		t.Fatal(err)
	}
	wire := string(b)
	if !strings.Contains(wire, `"lineage":"1"`) {
		t.Errorf("the platform cannot tell which history 0/200 belongs to:\n%s", wire)
	}
	for _, stale := range []string{"never read", "since the last acknowledgement"} {
		if strings.Contains(wire, stale) {
			t.Errorf("the signal still makes the server-based claim %q:\n%s", stale, wire)
		}
	}
	for _, want := range []string{"lineage 1", "through 0/200", "unknown", "the server had confirmed 0/100"} {
		if !strings.Contains(sg.Explanation, want) {
			t.Errorf("the headline lacks %q: %q", want, sg.Explanation)
		}
	}

	// Two histories that reuse a position are two records with two ids.
	other, _ := gapFinding(lost, "s", "db", "2", t0, "0/200")
	if other.FindingID == f.FindingID {
		t.Errorf("lineages 1 and 2 at 0/200 share id %s", f.FindingID)
	}
	if other.Coverage.Lineage != "2" || f.Coverage.Lineage != "1" {
		t.Errorf("lineage not carried: %q and %q", f.Coverage.Lineage, other.Coverage.Lineage)
	}

	// The missing-slot headline says the same thing the check does.
	m, _ := gapFinding(retention.Observation{Slot: "s", Exists: false}, "s", "db", "1", t0, "0/200")
	if strings.Contains(m.Explanation, "since the last acknowledgement") || !strings.Contains(m.Explanation, "through 0/200") {
		t.Errorf("missing-slot headline: %q", m.Explanation)
	}

	// The terminal fallback, which has no ledger, claims no boundary and no reading.
	for _, obs := range []retention.Observation{lost, {Slot: "s", Exists: false}} {
		line := retentionLine(obs, "s")
		if strings.Contains(line, "never read") || strings.Contains(line, "0/") {
			t.Errorf("the ledger-less line claims what it cannot know: %q", line)
		}
	}
}

// The moment the limitation starts to matter, the terminal says so: at the
// first failed connection of a run of failures, when a retry is coming, the
// operator is told that no gap signal is written while reconnecting and that
// the platform's liveness expectation is what notices the silence. Once per
// run of failures -- not on every retry, and not on the last attempt, after
// which the stream ends and the reporter runs.
func TestRetryingSaysThePlatformMustNoticeTheSilence(t *testing.T) {
	failing := errors.New(`replication slot "s" does not exist`)
	notice := "NO COVERAGE-GAP SIGNAL IS WRITTEN WHILE RECONNECTING"

	first := strings.Join(supervisionLines(supervisor.Event{Attempt: 1, Consecutive: 1, Err: failing, Backoff: time.Second}), "\n")
	for _, want := range []string{notice, "Elastio", "liveness"} {
		if !strings.Contains(first, want) {
			t.Errorf("the first failed connection does not say %q:\n%s", want, first)
		}
	}

	again := strings.Join(supervisionLines(supervisor.Event{Attempt: 2, Consecutive: 2, Err: failing, Backoff: 2 * time.Second}), "\n")
	if strings.Contains(again, notice) {
		t.Errorf("the notice repeats on every retry:\n%s", again)
	}

	// A stream that ran for an hour and then lost its slot is a NEW run of
	// failures, and the operator is told again.
	midRun := strings.Join(supervisionLines(supervisor.Event{Attempt: 9, Consecutive: 1, Ran: time.Hour, Err: failing, Backoff: time.Second}), "\n")
	if !strings.Contains(midRun, notice) {
		t.Errorf("a slot lost mid-run did not warn:\n%s", midRun)
	}

	last := strings.Join(supervisionLines(supervisor.Event{Attempt: 5, Consecutive: 5, Err: failing}), "\n")
	if strings.Contains(last, notice) {
		t.Errorf("the last attempt warns about a retry that is not coming; the reporter runs next:\n%s", last)
	}
}

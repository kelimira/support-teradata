package supervisor_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/source"
	"github.com/elastio/database-monitoring-agent/internal/source/fixture"
	"github.com/elastio/database-monitoring-agent/internal/supervisor"
)

func envelopes(t *testing.T, id string, from, count int) []evidence.Envelope {
	t.Helper()
	ts, err := evidence.NewTimestampFromLayout("2026-08-21T00:00:00.000000Z")
	if err != nil {
		t.Fatalf("timestamp: %v", err)
	}
	var out []evidence.Envelope
	for i := 0; i < count; i++ {
		ord := uint64((from + i) * 100)
		v := "row"
		out = append(out, evidence.Envelope{
			SchemaVersion: "1", SourceID: id, SourceType: evidence.SourcePostgreSQL,
			Lineage: "1", TransactionRef: "t",
			Begin:      evidence.Position{Raw: "0/1", Ordinal: ord - 1},
			Commit:     evidence.Position{Raw: "0/2", Ordinal: ord},
			CommitTime: ts,
			Changes: []evidence.Change{{
				Seq: 0, Operation: evidence.OpDelete, Schema: "public", Table: "orders",
				Key: map[string]*string{"id": &v},
			}},
		})
	}
	return out
}

// failing wraps a source and stops it partway, as a server restart does.
type failing struct {
	source.Source
	after int
	err   error
}

func (f *failing) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	in, _ := f.Source.Envelopes(ctx)
	out := make(chan evidence.Envelope)
	errs := make(chan error, 1)
	go func() {
		defer close(out)
		defer close(errs)
		n := 0
		for env := range in {
			select {
			case out <- env:
			case <-ctx.Done():
				return
			}
			n++
			if n >= f.after {
				errs <- f.err
				return
			}
		}
	}()
	return out, errs
}

// TestAStreamThatDiesIsPickedUpAgain is the defect, reduced: one restart used to
// end monitoring permanently.
func TestAStreamThatDiesIsPickedUpAgain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quell.ndjson")
	led, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	defer led.Close()

	all := envelopes(t, "sup", 1, 9)
	boom := errors.New("receive message failed: unexpected EOF")

	attempts := 0
	connect := func(ctx context.Context) (source.Source, error) {
		attempts++
		// Every attempt resumes from what the LEDGER holds, which is what a
		// real source does: PostgreSQL restarts the stream at the confirmed
		// position.
		pos, ok, err := led.Accepted(ctx, "sup", "1")
		if err != nil {
			return nil, err
		}
		remaining := all
		if ok {
			remaining = nil
			for _, e := range all {
				if e.Commit.Ordinal > pos.Ordinal {
					remaining = append(remaining, e)
				}
			}
		}
		src := fixture.New("sup", remaining)
		if attempts <= 2 {
			// The first two runs die after three transactions.
			return &failing{Source: src, after: 3, err: boom}, nil
		}
		return src, nil
	}

	var events []supervisor.Event
	s := supervisor.New(connect, led, supervisor.Options{
		Backoff:     func(int) time.Duration { return time.Millisecond },
		Observe:     func(e supervisor.Event) { events = append(events, e) },
		MaxAttempts: 10,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := s.Run(ctx); err != nil {
		t.Fatalf("supervisor: %v", err)
	}

	if attempts < 3 {
		t.Fatalf("connected %d time(s); a stream that died was not picked up again", attempts)
	}

	// THE PROPERTY: every transaction is in the ledger exactly once, across two
	// deaths. Reconnecting is worth nothing if the evidence does not survive it.
	got, err := led.Since(ctx, "sup", "1", evidence.Position{}, 0)
	if err != nil {
		t.Fatalf("since: %v", err)
	}
	if len(got) != len(all) {
		t.Fatalf("the ledger holds %d transactions after two restarts, want %d",
			len(got), len(all))
	}
	seen := map[string]int{}
	for _, e := range got {
		seen[e.LogicalID()]++
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("%s appears %d times; a reconnect must redeliver, not duplicate", id, n)
		}
	}

	// And the failures were REPORTED. A supervisor that recovers silently is
	// how an outage that recurs every ten minutes goes unnoticed for a month.
	reported := 0
	for _, e := range events {
		if e.Err != nil {
			reported++
			if e.Backoff == 0 {
				t.Errorf("attempt %d reported a failure with no backoff", e.Attempt)
			}
		}
	}
	if reported < 2 {
		t.Errorf("%d failure(s) reported, want at least 2: the caller cannot see what it "+
			"is not told, and nothing else is watching", reported)
	}
}

// TestCancellationIsNotAFailure. A caller stopping the supervisor is an orderly
// shutdown, and reporting it as an outage would make the two indistinguishable
// in exactly the logs somebody reads during an incident.
//
// The run must FAIL as well as be cancelled, or this passes for the wrong
// reason. An earlier version cancelled before a clean run, so it exercised the
// "the stream ended by itself" branch instead -- and a mutation that reported
// cancellation as failure survived it.
func TestCancellationIsNotAFailure(t *testing.T) {
	led := ledger.NewMemory()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	boom := errors.New("connection reset by peer")
	connect := func(context.Context) (source.Source, error) {
		// The caller asks us to stop, and the connection also fails. Both are
		// true at once during a shutdown that races an outage, which is exactly
		// when the distinction matters.
		cancel()
		return nil, boom
	}
	// MaxAttempts 1, and that is the whole point of the number.
	//
	// With a larger one the supervisor reaches the backoff wait, whose select
	// also returns on a cancelled context -- so the check after the run is
	// redundant and a mutation removing it survives. At the last permitted
	// attempt the two paths separate: cancelled must still be a clean stop, and
	// "gave up after 1 attempt" is the wrong thing to tell somebody who asked
	// the process to exit.
	s := supervisor.New(connect, led, supervisor.Options{
		Backoff:     func(int) time.Duration { return time.Hour },
		MaxAttempts: 1,
	})

	if err := s.Run(ctx); err != nil {
		t.Errorf("a cancelled supervisor returned %v, want nil: an orderly stop must not "+
			"read as the outage this package exists to survive", err)
	}
}

// closing records whether a source was closed, because a leaked one holds the
// replication slot's connection.
type closing struct {
	source.Source
	closed *int
}

func (c *closing) Close() error {
	*c.closed++
	return c.Source.Close()
}

// TestEveryAttemptClosesItsSource.
//
// PostgreSQL permits ONE consumer per replication slot. A source left open
// keeps that connection, so the next attempt competes with the corpse of the
// last one and never wins -- turning a recoverable outage into a permanent one,
// which is the exact failure this package was written to end.
func TestEveryAttemptClosesItsSource(t *testing.T) {
	led := ledger.NewMemory()
	boom := errors.New("unexpected EOF")
	closed := 0
	attempts := 0

	connect := func(context.Context) (source.Source, error) {
		attempts++
		src := fixture.New("sup", envelopes(t, "sup", attempts*10, 2))
		return &closing{Source: &failing{Source: src, after: 1, err: boom}, closed: &closed}, nil
	}
	s := supervisor.New(connect, led, supervisor.Options{
		Backoff:     func(int) time.Duration { return time.Millisecond },
		MaxAttempts: 4,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = s.Run(ctx)

	if attempts == 0 {
		t.Fatal("nothing was attempted, so this asserts nothing")
	}
	if closed != attempts {
		t.Errorf("%d attempt(s) and %d close(s); a source left open holds the slot's "+
			"connection and the next attempt cannot have it", attempts, closed)
	}
}

// TestItGivesUpWhenToldTo, so a test or a one-shot run cannot hang forever on a
// source that will never work.
func TestItGivesUpWhenToldTo(t *testing.T) {
	led := ledger.NewMemory()
	boom := errors.New("nope")
	tries := 0
	connect := func(context.Context) (source.Source, error) {
		tries++
		return nil, boom
	}
	s := supervisor.New(connect, led, supervisor.Options{
		Backoff:     func(int) time.Duration { return time.Millisecond },
		MaxAttempts: 3,
	})

	err := s.Run(context.Background())
	if err == nil {
		t.Fatal("a supervisor that can never connect returned success")
	}
	if tries != 3 {
		t.Errorf("tried %d times, want 3", tries)
	}
	if !errors.Is(err, boom) {
		t.Errorf("the reason was lost: %v", err)
	}
}

// The backoff must actually grow, and must stop growing. An unbounded one waits
// hours while the slot holds write-ahead log on the customer's disk.
func TestBackoffGrowsAndIsCapped(t *testing.T) {
	prev := time.Duration(0)
	for attempt := 1; attempt <= 12; attempt++ {
		d := supervisor.DefaultBackoff(attempt)
		if d < prev {
			t.Errorf("attempt %d waits %v, less than attempt %d's %v", attempt, d, attempt-1, prev)
		}
		if d > time.Minute {
			t.Errorf("attempt %d waits %v, above the cap; the slot holds WAL for the whole wait", attempt, d)
		}
		prev = d
	}
	if supervisor.DefaultBackoff(1) > 2*time.Second {
		t.Errorf("the first retry waits %v; a routine restart should be picked up promptly",
			supervisor.DefaultBackoff(1))
	}
}

func TestMain(m *testing.M) { os.Exit(m.Run()) }

// TestAWrappedCancellationFromElsewhereIsAnOutage.
//
// The check used to be on the shape of the error, so a source failing with
// something that merely WRAPPED context.Canceled ended the loop: Run returned
// nil after one attempt and the caller was told the stream had ended by itself.
// That is the defect this package exists to prevent, arriving through a
// different door and reporting nothing.
//
// The supervisor's OWN context decides. A cancellation from anywhere else is
// somebody else's, and for a live source it is an outage like any other.
func TestAWrappedCancellationFromElsewhereIsAnOutage(t *testing.T) {
	led := ledger.NewMemory()
	// Not this supervisor's context: a source's own lifetime, a request scope,
	// a library that wraps whatever it saw.
	elsewhere := fmt.Errorf("receive: %w", context.Canceled)

	// FROM THE SOURCE, NOT FROM connect. This is the whole test.
	//
	// It used to return `elsewhere` from connect — and once() returns a connect
	// error before it ever reaches the guard being tested. So reverting the
	// guard to match the error's SHAPE left this test green. A probe driving
	// the same error from the source instead:
	//
	//	shipped: attempts=3  err="supervisor gave up after 3 attempt(s): ..."
	//	mutant : attempts=1  err=<nil>   <- told the stream ended by itself
	//
	// The guard sits on the path a running stream fails on, so the test has to
	// get a stream running and then fail it.
	attempts := 0
	connect := func(context.Context) (source.Source, error) {
		attempts++
		src := fixture.New("sup", envelopes(t, "sup", 1, 4))
		return &failing{Source: src, after: 1, err: elsewhere}, nil
	}

	var events []supervisor.Event
	s := supervisor.New(connect, led, supervisor.Options{
		Backoff:     func(int) time.Duration { return time.Millisecond },
		Observe:     func(e supervisor.Event) { events = append(events, e) },
		MaxAttempts: 3,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	err := s.Run(ctx)

	if attempts != 3 {
		t.Errorf("attempted %d time(s), want 3: a cancellation from elsewhere ended "+
			"monitoring while this supervisor's context was still alive", attempts)
	}
	if err == nil {
		t.Error("the run reported success after giving up on a live source")
	}

	// AND NOBODY WAS TOLD THE STREAM ENDED BY ITSELF. An Event with a nil Err
	// means exactly that, and the package comment says it must never happen for
	// a live source. It is also the only observable difference on the mutant's
	// first attempt, so without this the attempt count alone could be satisfied
	// by a supervisor that reconnected for the wrong reason.
	for i, e := range events {
		if e.Err == nil {
			t.Errorf("event %d reports Err nil, which tells the caller the stream ended "+
				"by itself — it was cancelled by somebody else, which for a live source "+
				"is an outage", i)
		}
	}
}

// THE CLAMP INSIDE THE SHIFT, WHICH THE RANGE 1..12 CANNOT SEE.
//
// DefaultBackoff is `time.Second << uint(min(attempt-1, 6))`. Without the min,
// the shift runs off the end of an int64 and the duration goes NEGATIVE and
// then to zero — a busy-loop reconnecting against a database that is down,
// which is the opposite of a backoff and worse than no supervisor at all.
//
// TestBackoffGrowsAndIsCapped walks attempts 1..12, where the `> time.Minute`
// clamp masks it: every value there is already pinned to a minute whether the
// shift is sane or not. So the min was untested, and dropping it survived a
// mutation run. Measured under that mutant: attempt 35 gave
// -351909h41m29.709551616s and attempt 64 gave 0s.
func TestBackoffStaysSaneFarPastTheCap(t *testing.T) {
	for _, attempt := range []int{13, 32, 33, 34, 35, 63, 64, 65, 100, 1000} {
		got := supervisor.DefaultBackoff(attempt)
		if got <= 0 {
			t.Errorf("attempt %d backs off for %v; a non-positive wait is a busy-loop "+
				"against a database that is down", attempt, got)
		}
		if got != time.Minute {
			t.Errorf("attempt %d backs off for %v, want the %v cap", attempt, got, time.Minute)
		}
	}
}

// A BACKOFF THAT IGNORES A CANCELLATION IS A SHUTDOWN THAT HANGS.
//
// Run waits between attempts with a select on time.After AND ctx.Done. Replace
// it with a bare `<-time.After(wait)` and everything still passes, because the
// one test that cancels sets MaxAttempts: 1 so the wait is never reached — its
// own comment says so.
//
// The cost is not theoretical: DefaultBackoff caps at a minute, so ^C or a
// SIGTERM would be ignored for up to sixty seconds while the process sits in a
// sleep. Measured on the mutant with a five-second backoff: 5s to stop, against
// 150ms shipped.
func TestCancellingDuringTheBackoffStopsPromptly(t *testing.T) {
	led := ledger.NewMemory()
	connect := func(context.Context) (source.Source, error) {
		return nil, errors.New("connection refused")
	}

	// Long enough that a wait which ignores cancellation is unmistakable, and
	// short enough that this test cannot hang the suite if it regresses.
	s := supervisor.New(connect, led, supervisor.Options{
		Backoff: func(int) time.Duration { return 5 * time.Second },
	})

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(80 * time.Millisecond)
		cancel()
	}()

	started := time.Now()
	if err := s.Run(ctx); err != nil {
		t.Fatalf("a cancelled run is a clean stop: %v", err)
	}
	took := time.Since(started)

	if took > 2*time.Second {
		t.Errorf("took %v to stop after a cancellation, with a 5s backoff in progress: "+
			"the wait between attempts is not watching the context, so a shutdown waits out "+
			"the whole backoff — up to a minute at the default cap", took)
	}
}

// A DATABASE THAT RESTARTS WEEKLY MUST NOT REACH A SIXTY-SECOND RECONNECT.
//
// The backoff only ever grew. DefaultBackoff(1..9) is
//
//	1s 2s 4s 8s 16s 32s 1m 1m 1m
//
// so the seventh consecutive failure reaches the cap and every one after it
// waits a minute — a database restarted once a week gets there in seven
// restarts, with the replication slot holding write-ahead log throughout. The
// attempt counter only incremented; Event.Ran was captured, printed, and never
// used to decide anything.
//
// The rule is that a run which outlasted the wait before it resets the backoff.
// No threshold: the backoff is the supervisor's own estimate of how long until
// retrying is worthwhile, so outliving it is evidence that supersedes the
// failure.
func TestAHealthyRunResetsTheBackoff(t *testing.T) {
	led := ledger.NewMemory()
	boom := errors.New("receive message failed: unexpected EOF")

	// Each attempt runs for 50ms and then dies — comfortably longer than the
	// 1ms backoff below, so every run has earned a reset.
	connect := func(ctx context.Context) (source.Source, error) {
		src := fixture.New("sup", envelopes(t, "sup", 1, 2))
		return &lingering{Source: src, after: 50 * time.Millisecond, err: boom}, nil
	}

	var waits []time.Duration
	s := supervisor.New(connect, led, supervisor.Options{
		// The real curve, scaled down so the test is fast: it grows with the
		// consecutive count and would climb without the reset.
		Backoff:     func(n int) time.Duration { return time.Duration(1<<uint(min(n-1, 6))) * time.Millisecond },
		Observe:     func(e supervisor.Event) { waits = append(waits, e.Backoff) },
		MaxAttempts: 7,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = s.Run(ctx)

	if len(waits) < 6 {
		t.Fatalf("only %d attempts observed, want at least 6", len(waits))
	}
	// Every run outlived its wait, so every backoff should be the first step.
	for i, w := range waits[:len(waits)-1] {
		if w != time.Millisecond {
			t.Errorf("attempt %d backed off %v, want %v: a run that outlasted its wait "+
				"did not reset the backoff, so a database that restarts periodically "+
				"climbs to the cap and stays there\nall waits: %v",
				i+1, w, time.Millisecond, waits)
		}
	}
}

// And the reset does NOT make a down database retry for ever: MaxAttempts
// counts total attempts, not consecutive ones. A flapping database must still
// be given up on by a command that has to finish.
func TestTheResetDoesNotDefeatTheAttemptLimit(t *testing.T) {
	led := ledger.NewMemory()
	boom := errors.New("connection refused")

	attempts := 0
	connect := func(ctx context.Context) (source.Source, error) {
		attempts++
		src := fixture.New("sup", envelopes(t, "sup", 1, 2))
		return &lingering{Source: src, after: 30 * time.Millisecond, err: boom}, nil
	}

	s := supervisor.New(connect, led, supervisor.Options{
		Backoff:     func(int) time.Duration { return time.Millisecond },
		MaxAttempts: 4,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := s.Run(ctx); err == nil {
		t.Fatal("a database that never stayed up was reported as a success")
	}
	if attempts != 4 {
		t.Errorf("attempted %d time(s), want 4: every run resets the backoff, and the "+
			"attempt LIMIT must count total attempts rather than consecutive ones or a "+
			"flapping database is retried for ever", attempts)
	}
}

// lingering runs for a while and then fails — a stream that came up, worked,
// and was killed. `failing` fails after N envelopes, which is too fast to
// outlast any wait.
type lingering struct {
	source.Source
	after time.Duration
	err   error
}

func (l *lingering) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	in, _ := l.Source.Envelopes(ctx)
	out := make(chan evidence.Envelope)
	errs := make(chan error, 1)
	go func() {
		defer close(out)
		defer close(errs)
		deadline := time.After(l.after)
		for {
			select {
			case env, ok := <-in:
				if !ok {
					<-deadline
					errs <- l.err
					return
				}
				select {
				case out <- env:
				case <-ctx.Done():
					return
				}
			case <-deadline:
				errs <- l.err
				return
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, errs
}

// AND A RUN THAT DIES FAST MUST STILL ESCALATE.
//
// The reset is a comparison, and a test that only ever feeds it healthy runs
// cannot tell the comparison from `if true`. Proven: replacing the condition
// with an unconditional reset passed everything above.
//
// A database that is genuinely down fails immediately — far inside its wait —
// so nothing has superseded the failure and the backoff must grow. This is the
// half that makes the backoff a backoff.
func TestARunThatDiesInsideItsWaitStillEscalates(t *testing.T) {
	led := ledger.NewMemory()
	boom := errors.New("connection refused")

	connect := func(context.Context) (source.Source, error) {
		// Fails on the first envelope: microseconds, far inside any wait below.
		src := fixture.New("sup", envelopes(t, "sup", 1, 4))
		return &failing{Source: src, after: 1, err: boom}, nil
	}

	var waits []time.Duration
	s := supervisor.New(connect, led, supervisor.Options{
		// 20ms floor so a fast failure is unambiguously shorter than the wait,
		// with margin for a loaded machine.
		Backoff:     func(n int) time.Duration { return time.Duration(1<<uint(min(n-1, 4))) * 20 * time.Millisecond },
		Observe:     func(e supervisor.Event) { waits = append(waits, e.Backoff) },
		MaxAttempts: 5,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = s.Run(ctx)

	if len(waits) < 4 {
		t.Fatalf("only %d attempts observed, want at least 4: %v", len(waits), waits)
	}
	want := []time.Duration{20 * time.Millisecond, 40 * time.Millisecond, 80 * time.Millisecond, 160 * time.Millisecond}
	for i, w := range want {
		if waits[i] != w {
			t.Fatalf("backoff did not escalate on a database that is down.\n"+
				"got  %v\nwant %v as the first four\n"+
				"a run that failed inside its own wait has not earned a reset — "+
				"if it had, this would be a busy-loop against a dead database", waits, want)
		}
	}
}

// A SLOW REFUSAL IS NOT UPTIME.
//
// `once()` is connect-then-stream, and the reset compares against how long the
// run lasted. When that measurement included CONNECT, a server that took a
// while to say no read as a healthy run — so the slower and sicker the server,
// the more completely the backoff was disabled. Measured on the first version:
//
//	refuses in 0ms     waits 20ms 40ms 80ms 160ms   escalates
//	refuses in 150ms   waits 20ms 20ms 20ms 20ms    pinned
//
// Same server, same error every attempt, nothing resembling health. The only
// variable was how slowly it refused. With DefaultBackoff that is a 1/second
// connection storm against a database already in trouble, each retry costing it
// a backend fork — and it is exactly inverted from what a backoff is for.
func TestASlowRefusalIsNotCountedAsUptime(t *testing.T) {
	for _, hold := range []time.Duration{0, 150 * time.Millisecond} {
		var waits []time.Duration
		connect := func(context.Context) (source.Source, error) {
			// Connect latency, then failure. The stream never starts.
			time.Sleep(hold)
			return nil, errors.New("connection reset by peer")
		}
		s := supervisor.New(connect, ledger.NewMemory(), supervisor.Options{
			Backoff:     func(n int) time.Duration { return time.Duration(1<<uint(min(n-1, 5))) * 20 * time.Millisecond },
			Observe:     func(e supervisor.Event) { waits = append(waits, e.Backoff) },
			MaxAttempts: 5,
		})
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		_ = s.Run(ctx)
		cancel()

		want := []time.Duration{20 * time.Millisecond, 40 * time.Millisecond, 80 * time.Millisecond, 160 * time.Millisecond}
		if len(waits) < len(want) {
			t.Fatalf("refusing after %v: only %d attempts, want at least %d", hold, len(waits), len(want))
		}
		for i, w := range want {
			if waits[i] != w {
				t.Fatalf("a server that refuses after %v did not escalate.\ngot  %v\nwant %v as the first four\n"+
					"the time spent FAILING TO CONNECT is being counted as uptime, so the sicker "+
					"the server the less the backoff backs off", hold, waits[:len(want)], want)
			}
		}
	}
}

// THE THRESHOLD, NOT JUST ITS SIGN.
//
// The reset is "outlasted the wait before it" — an equality-anchored relation,
// and the one thing the other tests do not pin. They feed 50x the wait and
// 0.003x the wait, so ANY monotone predicate true at one end and false at the
// other passes them: `ran > lastWait/2` and `ran > lastWait*2` both survived a
// mutation run.
//
// These two runs straddle the boundary closely enough that only the documented
// relation satisfies both.
func TestTheResetHappensAtTheWaitAndNotNearIt(t *testing.T) {
	// 250ms rather than 100ms so the straddle has real margin. At 100ms the
	// 0.7x run sits 30ms under its wait, and 30ms of scheduler delay on a
	// loaded machine flips the comparison — which is the shape of failure that
	// passes locally and reds in CI. At 250ms it takes 75ms.
	const wait = 250 * time.Millisecond

	run := func(t *testing.T, ratio float64) []time.Duration {
		t.Helper()
		var waits []time.Duration
		connect := func(context.Context) (source.Source, error) {
			src := fixture.New("sup", envelopes(t, "sup", 1, 2))
			return &lingering{
				Source: src,
				after:  time.Duration(float64(wait) * ratio),
				err:    errors.New("receive message failed: unexpected EOF"),
			}, nil
		}
		s := supervisor.New(connect, ledger.NewMemory(), supervisor.Options{
			Backoff:     func(n int) time.Duration { return time.Duration(1<<uint(min(n-1, 4))) * wait },
			Observe:     func(e supervisor.Event) { waits = append(waits, e.Backoff) },
			MaxAttempts: 4,
		})
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		_ = s.Run(ctx)
		return waits
	}

	// 0.7x the wait: inside it, so no reset — the backoff must climb. A
	// predicate keyed on lastWait/2 would reset here and pin it.
	if w := run(t, 0.7); len(w) < 3 || w[1] != 2*wait || w[2] != 4*wait {
		t.Errorf("a run at 0.7x its wait reset the backoff.\ngot %v\nwant it to climb %v %v %v\n"+
			"the reset fires below the wait, so a run that never outlasted it is treated as healthy",
			w, wait, 2*wait, 4*wait)
	}

	// 1.5x the wait: outlasted it, so every backoff stays at the first step. A
	// predicate keyed on lastWait*2 would fail to reset and climb instead.
	if w := run(t, 1.5); len(w) < 3 || w[1] != wait || w[2] != wait {
		t.Errorf("a run at 1.5x its wait did not reset the backoff.\ngot %v\nwant every step at %v\n"+
			"the reset fires above the wait, so a run that outlasted it is treated as unhealthy",
			w, wait)
	}
}

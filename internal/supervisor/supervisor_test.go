package supervisor_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/ledger"
	"github.com/kelimira/quell/internal/source"
	"github.com/kelimira/quell/internal/source/fixture"
	"github.com/kelimira/quell/internal/supervisor"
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

	attempts := 0
	connect := func(context.Context) (source.Source, error) {
		attempts++
		return nil, elsewhere
	}
	s := supervisor.New(connect, led, supervisor.Options{
		Backoff:     func(int) time.Duration { return time.Millisecond },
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
}

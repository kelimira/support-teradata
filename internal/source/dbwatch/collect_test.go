package dbwatch_test

import (
	"context"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/bus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/source/dbwatch"
)

// slowBus delivers events with a gap between them, so a transaction takes
// longer to arrive than a window watching transaction boundaries would allow.
type slowBus struct {
	events []bus.Event
	gap    time.Duration
}

func (s *slowBus) Events(ctx context.Context) (<-chan bus.Event, <-chan error) {
	out := make(chan bus.Event)
	errs := make(chan error, 1)
	go func() {
		defer close(out)
		defer close(errs)
		for _, ev := range s.events {
			select {
			case <-time.After(s.gap):
			case <-ctx.Done():
				return
			}
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
		}
		<-ctx.Done()
	}()
	return out, errs
}

func (s *slowBus) Close() error { return nil }

func bigEnvelope(t *testing.T, rows int) evidence.Envelope {
	t.Helper()
	ts, err := evidence.NewTimestampFromLayout("2026-08-21T00:00:00.000000Z")
	if err != nil {
		t.Fatalf("timestamp: %v", err)
	}
	env := evidence.Envelope{
		SchemaVersion: "1", SourceID: "slow", SourceType: evidence.SourcePostgreSQL,
		Lineage: "1", TransactionRef: "900",
		Begin:      evidence.Position{Raw: "0/1000", Ordinal: 4096},
		Commit:     evidence.Position{Raw: "0/2000", Ordinal: 8192},
		CommitTime: ts,
	}
	for i := 0; i < rows; i++ {
		v := "x"
		env.Changes = append(env.Changes, evidence.Change{
			Seq: i, Operation: evidence.OpDelete, Schema: "public", Table: "t",
			Key: map[string]*string{"id": &v},
		})
	}
	return env
}

// TestALongTransactionOutlastsTheIdleWindow is a regression test for a defect
// that reported a table being emptied as "no transactions".
//
// A transaction is emitted only when its LAST event lands, so a window watching
// transaction boundaries sees nothing at all while a large one streams in. The
// demo's own guard caught it: one transaction of 17,945 rows outlasted a
// two-second window, the read was cut mid-transaction, and the verdict was
// computed over nothing while a table sat 95% destroyed.
//
// Twenty events at a 40ms gap is 800ms of streaming against a 200ms window --
// the same shape, four seconds faster.
func TestALongTransactionOutlastsTheIdleWindow(t *testing.T) {
	want := bigEnvelope(t, 20)
	slow := &slowBus{events: bus.Encode(want), gap: 40 * time.Millisecond}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	got, err := dbwatch.CollectUntilIdle(ctx, slow, "slow", 200*time.Millisecond,
		dbwatch.WithLogger(quiet()))
	if err != nil {
		t.Fatalf("collect: %v", err)
	}

	if len(got.Envelopes) != 1 {
		t.Fatalf("collected %d transactions from one that took longer to arrive than "+
			"the window, want 1; events seen: %d, incomplete: %v",
			len(got.Envelopes), got.Events, got.Incomplete)
	}
	if n := len(got.Envelopes[0].Changes); n != 20 {
		t.Fatalf("the transaction arrived with %d of 20 rows", n)
	}
	if got.Events != 20 {
		t.Fatalf("counted %d events, want 20", got.Events)
	}
}

// TestSilenceClosesTheWindow. The other half: the window must still close, or
// a run over a quiet bus never returns.
func TestSilenceClosesTheWindow(t *testing.T) {
	slow := &slowBus{events: nil, gap: time.Millisecond}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	start := time.Now()
	got, err := dbwatch.CollectUntilIdle(ctx, slow, "slow", 200*time.Millisecond,
		dbwatch.WithLogger(quiet()))
	if err != nil {
		t.Fatalf("collect: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("a quiet bus took %v to close its window", elapsed)
	}
	if len(got.Envelopes) != 0 || got.Incomplete {
		t.Fatalf("a quiet bus produced %d transactions, incomplete=%v",
			len(got.Envelopes), got.Incomplete)
	}
}

// TestIncompleteIsDistinguishedFromEmpty. "No transactions" over a stream that
// delivered thousands of rows is true and useless -- it reads as an empty
// stream rather than as one read from partway through.
func TestIncompleteIsDistinguishedFromEmpty(t *testing.T) {
	want := bigEnvelope(t, 6)
	beheaded := bus.Encode(want)[1:] // its opening was trimmed away

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	got, err := dbwatch.CollectUntilIdle(ctx,
		&slowBus{events: beheaded, gap: time.Millisecond}, "slow", 200*time.Millisecond,
		dbwatch.WithLogger(quiet()))
	if err != nil {
		t.Fatalf("collect: %v", err)
	}

	if len(got.Envelopes) != 0 {
		t.Fatal("emitted a transaction that arrived without its opening")
	}
	if !got.Incomplete {
		t.Fatalf("read %d events and completed nothing, but did not report it as "+
			"incomplete; that is indistinguishable from an empty stream", got.Events)
	}
	if got.Events != len(beheaded) {
		t.Fatalf("counted %d events, want %d", got.Events, len(beheaded))
	}
}

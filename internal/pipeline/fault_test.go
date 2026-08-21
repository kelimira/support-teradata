package pipeline_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/ledger"
	"github.com/kelimira/quell/internal/pipeline"
	"github.com/kelimira/quell/internal/source"
	"github.com/kelimira/quell/internal/source/fixture"
)

// The M3 fault matrix: terminate at every point in the accept/acknowledge cycle
// and assert that recovery leaves every committed transaction stored exactly
// once, logically.
//
// The existing tests in this package cover the ERROR paths -- what Run returns
// when a step fails. That is a different question from what the SYSTEM holds
// after the process dies and is restarted, which is the property the gate names
// and the one a customer's data depends on. A run that returns an error and a
// run that vanishes mid-loop are indistinguishable from the outside, and only
// the second is what a crash actually is.
//
// docs/design/testing.md: "terminate before publish, after publish, before
// ledger commit, after ledger commit, before and after acknowledgement. Every
// committed fixture appears exactly once logically after recovery."
//
// WHAT THIS MATRIX DOES NOT COVER, measured rather than assumed. Four defects
// were seeded into the pipeline to check that these tests would catch them.
// Two died here -- acknowledging before accepting, and skipping a failed accept
// instead of stopping. Two SURVIVED the matrix and were caught by sibling tests
// in this package: acknowledging env.Commit instead of the ledger's position
// (TestTheAcknowledgedPositionComesFromTheLedger) and removing the
// ledger-reports-nothing guard (TestALedgerReportingNothingAcceptedStopsTheRun).
//
// That is not a gap, and the distinction is worth stating: this matrix drives an
// IN-ORDER stream, where the envelope's position and the ledger's accepted
// position coincide, so no crash placement can separate them. Only a ledger that
// lags can, which is what those two tests construct. A reader who assumed the
// matrix covered the ordering rule as well would be wrong.

// errCrash stands in for the process disappearing. It is returned rather than
// panicking so the harness can distinguish "the run stopped here" from a test
// bug, but nothing downstream treats it as recoverable.
var errCrash = errors.New("simulated process termination")

// crashingLedger dies at a chosen point in the accept cycle, counting operations
// so the fault can be placed precisely.
type crashingLedger struct {
	inner ledger.Ledger

	// crashOnAccept: die on the Nth Accept, BEFORE storing. 0 disables.
	crashOnAccept int
	// crashAfterAccept: die on the Nth Accept, AFTER storing. The distinction
	// between these two is the whole matrix -- one loses the transaction, the
	// other keeps it and loses only the acknowledgement.
	crashAfterAccept int

	accepts int
}

func (c *crashingLedger) Accept(ctx context.Context, e evidence.Envelope) (bool, error) {
	c.accepts++
	if c.crashOnAccept != 0 && c.accepts == c.crashOnAccept {
		return false, errCrash
	}
	fresh, err := c.inner.Accept(ctx, e)
	if err != nil {
		return fresh, err
	}
	if c.crashAfterAccept != 0 && c.accepts == c.crashAfterAccept {
		return fresh, errCrash
	}
	return fresh, nil
}

func (c *crashingLedger) Get(ctx context.Context, id string) (evidence.Envelope, bool, error) {
	return c.inner.Get(ctx, id)
}

func (c *crashingLedger) Since(ctx context.Context, src, lin string, after evidence.Position, limit int) ([]evidence.Envelope, error) {
	return c.inner.Since(ctx, src, lin, after, limit)
}

func (c *crashingLedger) Accepted(ctx context.Context, src, lin string) (evidence.Position, bool, error) {
	return c.inner.Accepted(ctx, src, lin)
}

// checkpointingSource is a fixture source that can also acknowledge, and that
// can die at the acknowledgement itself.
type checkpointingSource struct {
	*fixture.Source

	crashOnAck    int // die on the Nth Acknowledge, BEFORE recording it
	crashAfterAck int // die on the Nth, AFTER recording it

	acks       int
	through    evidence.Position
	hasThrough bool
}

func (s *checkpointingSource) Acknowledge(ctx context.Context, p evidence.Position) error {
	s.acks++
	if s.crashOnAck != 0 && s.acks == s.crashOnAck {
		return errCrash
	}
	s.through, s.hasThrough = p, true
	if s.crashAfterAck != 0 && s.acks == s.crashAfterAck {
		return errCrash
	}
	return nil
}

var _ source.Checkpointer = (*checkpointingSource)(nil)

// TestFaultMatrix terminates at each point in the cycle, restarts against the
// SAME ledger, and asserts exactly-once.
func TestFaultMatrix(t *testing.T) {
	const total = 6

	for _, tc := range []struct {
		name string
		// where the fault is placed, as a 1-based operation ordinal
		crashOnAccept, crashAfterAccept, crashOnAck, crashAfterAck int
	}{
		{name: "before publish (first transaction never reaches the ledger)", crashOnAccept: 1},
		{name: "before publish, mid-stream", crashOnAccept: 4},
		{name: "after publish, before the ledger is asked what it holds", crashAfterAccept: 1},
		{name: "after ledger commit, mid-stream", crashAfterAccept: 4},
		{name: "before acknowledgement", crashOnAck: 3},
		{name: "after acknowledgement", crashAfterAck: 3},
		{name: "on the very last transaction", crashAfterAccept: total},
		{name: "no fault at all (control)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := ledger.NewMemory()
			envs := txns(t, total)

			// --- the run that dies ---
			crashed := &crashingLedger{
				inner:            store,
				crashOnAccept:    tc.crashOnAccept,
				crashAfterAccept: tc.crashAfterAccept,
			}
			src := &checkpointingSource{
				Source:        fixture.New("fault-src", envs),
				crashOnAck:    tc.crashOnAck,
				crashAfterAck: tc.crashAfterAck,
			}
			err := pipeline.New(src, crashed).Run(ctx)

			faulted := tc.crashOnAccept+tc.crashAfterAccept+tc.crashOnAck+tc.crashAfterAck > 0
			if faulted && !errors.Is(err, errCrash) {
				t.Fatalf("the fault was not reached: err = %v. A fault matrix entry that "+
					"never fires proves nothing", err)
			}
			if !faulted && err != nil {
				t.Fatalf("the control run failed: %v", err)
			}

			// --- recovery: a NEW pipeline, the SAME ledger, the source replayed ---
			//
			// Replayed from the beginning rather than from the acknowledged
			// position. A real source resumes from what it acknowledged, so
			// replaying everything is a strict superset: it re-delivers
			// transactions the ledger already holds, which is exactly the case
			// idempotency exists for and the case a narrower replay would skip.
			recovered := pipeline.New(
				&checkpointingSource{Source: fixture.New("fault-src", envs)}, store)
			if err := recovered.Run(ctx); err != nil {
				t.Fatalf("recovery failed: %v", err)
			}

			// --- the property ---
			for i, want := range envs {
				got, ok, err := store.Get(ctx, want.LogicalID())
				if err != nil {
					t.Fatalf("reading %s: %v", want.LogicalID(), err)
				}
				if !ok {
					t.Errorf("transaction %d (%s) is absent after recovery; a committed "+
						"transaction was lost", i, want.LogicalID())
					continue
				}
				if got.Commit.Raw != want.Commit.Raw {
					t.Errorf("transaction %d stored with commit %q, want %q",
						i, got.Commit.Raw, want.Commit.Raw)
				}
			}

			stored, err := store.Since(ctx, "fault-src", "1", evidence.Position{}, 1000)
			if err != nil {
				t.Fatalf("listing: %v", err)
			}
			if len(stored) != total {
				t.Errorf("the ledger holds %d transactions after recovery, want exactly %d; "+
					"a logical duplicate is as wrong as a loss", len(stored), total)
			}

			seen := map[string]int{}
			for _, e := range stored {
				seen[e.LogicalID()]++
			}
			for id, n := range seen {
				if n != 1 {
					t.Errorf("%s appears %d times; exactly-once is the whole contract", id, n)
				}
			}
		})
	}
}

// A crash between accepting and acknowledging must never leave the source
// believing it checkpointed further than the ledger holds. That direction is the
// unrecoverable one: PostgreSQL frees WAL behind an acknowledged position.
func TestACrashNeverAcknowledgesPastTheLedger(t *testing.T) {
	ctx := context.Background()

	for _, at := range []int{1, 2, 3, 4, 5, 6} {
		store := ledger.NewMemory()
		envs := txns(t, 6)

		src := &checkpointingSource{Source: fixture.New("fault-src", envs)}
		crashed := &crashingLedger{inner: store, crashAfterAccept: at}

		_ = pipeline.New(src, crashed).Run(ctx)

		if !src.hasThrough {
			continue // nothing was acknowledged, which is trivially safe
		}
		held, ok, err := store.Accepted(ctx, "fault-src", "1")
		if err != nil {
			t.Fatalf("Accepted: %v", err)
		}
		if !ok {
			t.Errorf("crash after accept %d: the source acknowledged %q while the ledger "+
				"reports nothing accepted", at, src.through.Raw)
			continue
		}
		if src.through.Raw > held.Raw {
			t.Errorf("crash after accept %d: the source acknowledged %q, beyond the ledger's "+
				"%q. WAL would be freed for evidence that is not stored", at, src.through.Raw, held.Raw)
		}
	}
}

// txns builds n valid, distinct committed transactions in commit order.
func txns(t *testing.T, n int) []evidence.Envelope {
	t.Helper()
	out := make([]evidence.Envelope, 0, n)
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("0/%04X", i*16)
		key := fmt.Sprintf("%d", i)
		e := evidence.Envelope{
			SchemaVersion:  evidence.SchemaVersion,
			SourceID:       "fault-src",
			SourceType:     evidence.SourcePostgreSQL,
			Lineage:        "1",
			TransactionRef: fmt.Sprintf("%d", 900+i),
			Begin:          evidence.Position{Raw: id, Ordinal: uint64(i)},
			Commit:         evidence.Position{Raw: id, Ordinal: uint64(i)},
			CommitTime:     evidence.NewTimestamp(time.Date(2026, 8, 20, 2, i, 0, 0, time.UTC)),
			Changes: []evidence.Change{{
				Seq: 0, Operation: evidence.OpDelete, Schema: "public", Table: "orders",
				Key: map[string]*string{"id": &key},
			}},
		}
		if err := e.Validate(); err != nil {
			t.Fatalf("fixture %d does not satisfy the contract: %v", i, err)
		}
		out = append(out, e)
	}
	return out
}

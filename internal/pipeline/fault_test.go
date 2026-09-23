package pipeline_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/pipeline"
	"github.com/elastio/database-monitoring-agent/internal/source"
	"github.com/elastio/database-monitoring-agent/internal/source/fixture"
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

	// mu guards accepts. The Ledger contract requires implementations to be
	// "safe for concurrent use ... safe by construction rather than by
	// convention", and a fake that is not cannot be handed to the conformance
	// suite -- which reports a data race on this counter the moment it is.
	mu sync.Mutex

	// crashOnAccept: die on the Nth Accept, BEFORE storing. 0 disables.
	crashOnAccept int
	// crashAfterAccept: die on the Nth Accept, AFTER storing. The distinction
	// between these two is the whole matrix -- one loses the transaction, the
	// other keeps it and loses only the acknowledgement.
	crashAfterAccept int

	accepts int
}

func (c *crashingLedger) Accept(ctx context.Context, e evidence.Envelope) (bool, error) {
	c.mu.Lock()
	c.accepts++
	n := c.accepts
	c.mu.Unlock()

	if c.crashOnAccept != 0 && n == c.crashOnAccept {
		return false, errCrash
	}
	fresh, err := c.inner.Accept(ctx, e)
	if err != nil {
		return fresh, err
	}
	if c.crashAfterAccept != 0 && n == c.crashAfterAccept {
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
	// Monotonic, like pgoutput.Source and replication.Conn: both refuse to move
	// a confirmed position backwards. A fake that records last-acked instead of
	// highest-acked would let a pipeline that acked 5 then 2 present 2, and pass
	// a safety assertion the real system would fail at 5.
	if !s.hasThrough || s.through.Before(p) {
		s.through, s.hasThrough = p, true
	}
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

	// Both ledgers, because the crash is only real for one of them.
	//
	// This matrix created ONE ledger and reused that object across the
	// simulated crash. A durable ledger behaves that way, so the test was right
	// FOR a durable ledger -- and could not observe that the only implementation
	// was a map in memory. Measured against a live PostgreSQL: ten transactions
	// accepted, the process restarted, ONE found, 450 deleted rows gone, and a
	// clean verdict issued over the survivor (#102). The fake was more capable
	// than the real thing, which is the shape of every blind gate in this
	// project.
	//
	// The file ledger's restart REOPENS the file, so recovery crosses the same
	// boundary a real restart does. The memory one cannot, and its restart is
	// honestly labelled as the no-op it is rather than dressed up.
	for _, impl := range []struct {
		name string
		open func(t *testing.T) (ledger.Ledger, func(*testing.T) ledger.Ledger)
	}{
		{
			name: "memory (restart is a no-op; it cannot survive one)",
			open: func(t *testing.T) (ledger.Ledger, func(*testing.T) ledger.Ledger) {
				m := ledger.NewMemory()
				return m, func(*testing.T) ledger.Ledger { return m }
			},
		},
		{
			name: "file (restart reopens, as a process restart does)",
			open: func(t *testing.T) (ledger.Ledger, func(*testing.T) ledger.Ledger) {
				path := filepath.Join(t.TempDir(), "quell.ndjson")
				l, err := ledger.OpenFile(path)
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				t.Cleanup(func() { l.Close() })
				return l, func(t *testing.T) ledger.Ledger {
					if err := l.Close(); err != nil {
						t.Fatalf("close before restart: %v", err)
					}
					reopened, err := ledger.OpenFile(path)
					if err != nil {
						t.Fatalf("reopen after the crash: %v", err)
					}
					t.Cleanup(func() { reopened.Close() })
					return reopened
				}
			},
		},
	} {
		t.Run(impl.name, func(t *testing.T) {
			runFaultMatrix(t, total, impl.open)
		})
	}
}

func runFaultMatrix(t *testing.T, total int, open func(*testing.T) (ledger.Ledger, func(*testing.T) ledger.Ledger)) {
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
			// Cancellable, and cancelled on the way out. A faulted Run returns
			// without draining the envelope channel, so the fixture's producer
			// blocks on send forever: measured, one leaked goroutine per faulted
			// run, twenty across a full matrix execution.
			//
			// That is faithful to a real crash, which kills the process and takes
			// the goroutine with it. It is not faithful to a TEST, where it means
			// this package can never run under a leak detector -- and a leak
			// detector is how the next such bug gets found in code that is not
			// simulating a crash.
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			store, restart := open(t)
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

			// What the ledger held AT THE MOMENT OF THE CRASH. Recorded before
			// recovery erases the difference: the eight rows produce eight
			// distinct crash states and exactly one post-recovery state, so
			// asserting only the latter is one assertion evaluated eight times.
			atCrash, _ := store.Since(ctx, "fault-src", "1", evidence.Position{}, 1000)
			ackedAtCrash := src.through
			t.Logf("at the crash: %d stored, acknowledged through %q", len(atCrash), ackedAtCrash.Raw)

			// THE RULE, checked at every placement rather than only after a
			// completed store. The first version looped only over crashAfter
			// placements -- the window in which the acknowledgement CANNOT lead
			// the ledger -- so the test named for the unrecoverable direction
			// could not fail for it.
			if src.hasThrough {
				held, ok, err := store.Accepted(ctx, "fault-src", "1")
				if err != nil {
					t.Fatalf("Accepted: %v", err)
				}
				if !ok {
					t.Errorf("the source acknowledged %q while the ledger reports nothing "+
						"accepted; WAL would be freed for evidence that is not stored",
						src.through.Raw)
				} else if held.Before(src.through) {
					// Position.Before, not Raw string comparison. evidence.Position
					// says Ordinal "is the only part downstream code may compare",
					// and real LSNs are variable-width hex where lexicographic and
					// numeric order disagree: "0/9F0" > "0/1A2B3C" as strings, and
					// far behind it as positions.
					t.Errorf("the source acknowledged %q (ordinal %d), beyond the ledger's "+
						"%q (ordinal %d). WAL would be freed for evidence that is not stored",
						src.through.Raw, src.through.Ordinal, held.Raw, held.Ordinal)
				}
			}

			faulted := tc.crashOnAccept+tc.crashAfterAccept+tc.crashOnAck+tc.crashAfterAck > 0
			if faulted && !errors.Is(err, errCrash) {
				t.Fatalf("the fault was not reached: err = %v. A fault matrix entry that "+
					"never fires proves nothing", err)
			}
			if !faulted && err != nil {
				t.Fatalf("the control run failed: %v", err)
			}

			// --- recovery, TWO ways, because they test different things ---
			//
			// Replaying from zero tests IDEMPOTENCY: it re-delivers transactions
			// the ledger already holds. That is what the first version of this
			// test did, and on its own it is not enough -- review demonstrated
			// that a pipeline acknowledging on receipt, losing one transaction
			// per crash permanently, passed every row. Replaying everything
			// structurally cannot exhibit loss, because nothing is ever skipped.
			//
			// Resuming from the checkpoint tests NO-LOSS, and it is what a real
			// source does: PostgreSQL restarts the stream at the confirmed
			// position and everything before it is gone. If the pipeline
			// acknowledged further than the ledger stored, the gap is skipped
			// here and never comes back.
			// Everything from here on talks to the ledger a restarted process
			// would find, which for the file implementation means a reopened
			// file and for the memory one means the same map.
			store = restart(t)

			// WHAT SURVIVED THE RESTART, asserted before any recovery runs.
			//
			// Without this the matrix still cannot see a ledger that forgets:
			// the replay-from-zero below re-accepts every transaction into an
			// empty ledger, so the final state is complete whatever the restart
			// lost. Proven by mutation -- a file ledger whose reopen recovered
			// nothing passed the entire matrix until this assertion existed.
			//
			// The property is the one the whole pipeline rests on: evidence the
			// ledger accepted before the crash is evidence it still holds after
			// it, because a replication position was acknowledged on the
			// strength of that acceptance and the write-ahead log behind it is
			// gone.
			afterRestart, err := store.Since(ctx, "fault-src", "1", evidence.Position{}, 1000)
			if err != nil {
				t.Fatalf("listing after the restart: %v", err)
			}
			if len(afterRestart) != len(atCrash) {
				t.Errorf("%d transaction(s) were accepted before the crash and %d survived it; "+
					"the ledger vouched for evidence it could not keep, and the write-ahead "+
					"log behind it has already been released",
					len(atCrash), len(afterRestart))
			}
			survived := map[string]bool{}
			for _, e := range afterRestart {
				survived[e.LogicalID()] = true
			}
			for _, e := range atCrash {
				if !survived[e.LogicalID()] {
					t.Errorf("%s was accepted before the crash and is absent after it", e.LogicalID())
				}
			}

			replayed := pipeline.New(
				&checkpointingSource{Source: fixture.New("fault-src", envs)}, store)
			if err := replayed.Run(ctx); err != nil {
				t.Fatalf("recovery by replay failed: %v", err)
			}

			resumeFrom := envs
			if src.hasThrough {
				resumeFrom = after(envs, src.through)
			}
			resumed := pipeline.New(
				&checkpointingSource{Source: fixture.New("fault-src", resumeFrom)}, store)
			if err := resumed.Run(ctx); err != nil {
				t.Fatalf("recovery by resume failed: %v", err)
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
		// A separate context for the RUN only: cancelling it releases the
		// producer the faulted run left blocked on send, while the assertions
		// below still need a live context to query the ledger.
		runCtx, cancel := context.WithCancel(ctx)
		store := ledger.NewMemory()
		envs := txns(t, 6)

		src := &checkpointingSource{Source: fixture.New("fault-src", envs)}
		crashed := &crashingLedger{inner: store, crashAfterAccept: at}

		_ = pipeline.New(src, crashed).Run(runCtx)
		cancel()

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

// after returns the envelopes strictly beyond p, which is what a source resuming
// from a checkpoint would deliver. Compared by Ordinal: Raw is a display form.
func after(envs []evidence.Envelope, p evidence.Position) []evidence.Envelope {
	out := make([]evidence.Envelope, 0, len(envs))
	for _, e := range envs {
		if p.Before(e.Commit) {
			out = append(out, e)
		}
	}
	return out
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

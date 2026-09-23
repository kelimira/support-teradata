package replication_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
	"github.com/elastio/database-monitoring-agent/internal/pipeline"
	"github.com/elastio/database-monitoring-agent/internal/replication"
	"github.com/elastio/database-monitoring-agent/internal/source"
)

// THE MEASUREMENT #102 WAS OPENED WITH, RE-RUN AGAINST A LIVE SERVER.
//
// The original: ten transactions streamed and acknowledged, the process
// restarted, and run 2 received ONE. Nine transactions and 450 deleted rows
// were gone permanently, run 2 exited cleanly, and nothing reported a loss.
//
// Three separate fixes since then bear on that scenario -- a durable ledger, a
// resume position taken from the end of the transaction rather than its commit
// (#105), and an acknowledgement capped at what the restarted process has seen
// (#153) -- and NONE of them was verified against the failure that motivated
// them. Each was verified at its own layer. This is the whole chain, across a
// restart, against a real PostgreSQL.
//
// It asserts three things a fixture cannot:
//
//   - the evidence run 1 accepted is still there after the process is gone
//   - run 2 receives what was committed while nothing was watching, and no more
//   - the two runs together hold every transaction exactly once
func TestLiveEvidenceSurvivesARestartAndTheStreamContinues(t *testing.T) {
	dsn := os.Getenv("QUELL_PG_DSN")
	if dsn == "" {
		t.Skip("QUELL_PG_DSN is not set; this test needs a PostgreSQL with wal_level=logical")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	admin, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		admin.Close(c)
	})

	holdSlotShared(t, ctx, admin)

	suffix := fmt.Sprintf("%d_%d", time.Now().UnixNano(), atomic.AddUint64(&liveSuffix, 1))
	table := "quell_restart_" + suffix
	pub := "quell_restart_pub_" + suffix
	slot := "quell_restart_slot_" + suffix

	exec := func(sql string) {
		t.Helper()
		if err := admin.Exec(ctx, sql).Close(); err != nil {
			t.Fatalf("%s: %v", strings.SplitN(sql, " ", 3)[0], err)
		}
	}

	exec(fmt.Sprintf("CREATE TABLE %s (id int primary key, note text)", table))
	exec(fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", pub, table))

	// Seed BEFORE the slot exists, so the 500-row insert is not itself a
	// transaction on the stream. It was, on the first run of this test, and the
	// count came back 11 of an expected 10 -- a reminder that the slot captures
	// the setup as readily as the subject.
	exec(fmt.Sprintf("INSERT INTO %s SELECT g, 'row ' || g FROM generate_series(1, 500) g", table))

	exec(fmt.Sprintf("SELECT pg_create_logical_replication_slot('%s', 'pgoutput')", slot))

	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		var err error
		for attempt := 0; attempt < 20; attempt++ {
			if err = admin.Exec(c, fmt.Sprintf("SELECT pg_drop_replication_slot('%s')", slot)).Close(); err == nil {
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
		if err != nil {
			t.Errorf("could not drop replication slot %s, which now pins WAL indefinitely: %v", slot, err)
		}
		if err := admin.Exec(c, fmt.Sprintf("DROP PUBLICATION IF EXISTS %s", pub)).Close(); err != nil {
			t.Errorf("could not drop publication %s: %v", pub, err)
		}
		if err := admin.Exec(c, fmt.Sprintf("DROP TABLE IF EXISTS %s", table)).Close(); err != nil {
			t.Errorf("could not drop table %s: %v", table, err)
		}
	})

	// A few rows deleted per transaction, so each one is real evidence rather
	// than an empty commit.
	const runOne, runTwo = 10, 5
	deleteBatch := func(from, count int) {
		t.Helper()
		for i := 0; i < count; i++ {
			lo := from + i*10
			exec(fmt.Sprintf("DELETE FROM %s WHERE id >= %d AND id < %d", table, lo, lo+10))
		}
	}
	deleteBatch(1, runOne)

	path := filepath.Join(t.TempDir(), "quell.ndjson")

	// --- run 1 ---------------------------------------------------------------
	got1, dup1, held1 := runThroughPipeline(t, ctx, dsn, slot, pub, path, runOne, false)
	if got1 != runOne {
		t.Fatalf("run 1 accepted %d transactions, expected %d", got1, runOne)
	}
	if held1 != runOne {
		t.Fatalf("run 1 left %d transactions in the ledger, expected %d", held1, runOne)
	}

	// --- the process is gone, and the database keeps working -----------------
	//
	// This is the window that matters. In #102 everything committed here was
	// lost: the slot had been told it could release the log, and the only
	// record of what had been seen died with the process.
	deleteBatch(101, runTwo)

	// --- run 2: a fresh source, a fresh connection, the same durable ledger ---
	got2, dup2, held2 := runThroughPipeline(t, ctx, dsn, slot, pub, path, runTwo, false)

	if got2 == 0 {
		t.Errorf("run 2 received nothing. %d transactions were committed while no process "+
			"was watching, and a restart that resumes at the wrong position never sees them",
			runTwo)
	}
	if got2 > runTwo {
		t.Errorf("run 2 accepted %d transactions but only %d were committed after run 1",
			got2, runTwo)
	}

	// DUPLICATES, NOT JUST ACCEPTED COUNTS.
	//
	// This assertion is why the test is a check rather than a coincidence.
	// Stats' accepted count EXCLUDES duplicates, so a slot that resumes at the
	// last acknowledged transaction instead of past it redelivers one, the
	// ledger recognises it, and accepted still reads 5. Reverting #105 left
	// every other assertion here passing.
	if dup1 != 0 {
		t.Errorf("run 1 saw %d duplicates on a fresh slot and ledger", dup1)
	}
	if dup2 != 0 {
		t.Errorf("run 2 was redelivered %d transaction(s) it already held; the slot resumed "+
			"AT the last acknowledged transaction rather than past it (#105)", dup2)
	}

	// THE HEADLINE. Every transaction, across both runs, held exactly once.
	if want := runOne + runTwo; held2 != want {
		t.Errorf("the ledger holds %d transactions after both runs, expected %d — "+
			"%d are unaccounted for. This is the measurement #102 was opened with, and "+
			"the number it reported was 1 of 10.", held2, want, want-held2)
	}

	t.Logf("restart measured: run 1 accepted %d (%d duplicate), %d committed while nothing "+
		"watched, run 2 accepted %d (%d duplicate), ledger holds %d of %d",
		got1, dup1, runTwo, got2, dup2, held2, runOne+runTwo)
}

// runThroughPipeline is one process: connect, stream until the database goes
// quiet, acknowledge through the ledger, close. It returns what this run
// accepted and what the ledger holds in total afterwards.
//
// The ledger is opened and closed inside, so the second call genuinely reopens
// a file the first call finished with — which is the part a same-process test
// would otherwise fake.
func runThroughPipeline(t *testing.T, ctx context.Context, dsn, slot, pub, path string, expect int, ackless bool) (accepted, duplicate, held int) {
	t.Helper()

	led, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("opening the ledger: %v", err)
	}
	defer func() {
		if err := led.Close(); err != nil {
			t.Errorf("closing the ledger: %v", err)
		}
	}()

	conn, err := replication.Connect(ctx, replication.Options{
		ConnString:  dsn,
		Slot:        slot,
		Publication: pub,
	})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close()

	// A DEADLINE RATHER THAN A SILENCE.
	//
	// This waited two seconds for the database to go quiet, which is what
	// cmd/quell-stream does and is wrong here: it holds a replication slot open
	// for seconds, and a sibling package's live test sets
	// max_slot_wal_keep_size server-wide and churns enough WAL to invalidate
	// every slot on the server, terminating this one's walsender (#150). Under
	// `go test ./...`, which runs packages concurrently, this test failed with
	//
	//	FATAL: terminating connection due to administrator command (SQLSTATE 57P01)
	//
	// Every transaction is committed before streaming starts, so the count is
	// known and there is nothing to wait for. Stopping on the count finishes in
	// milliseconds and the window closes rather than narrowing. The deadline
	// below is a failure timeout: reaching it means the server did not deliver
	// what it should have, and the assertions say which.
	run, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()

	src := &stopAfter{
		Source:  pgoutput.NewSource("restart", slot, conn),
		expect:  expect,
		cancel:  stop,
		ackless: ackless,
	}
	p := pipeline.New(src, led)
	if err := p.Run(run); err != nil &&
		!errors.Is(err, source.ErrEndOfStream) &&
		!errors.Is(err, context.Canceled) {
		t.Fatalf("pipeline: %v", err)
	}

	a, d, _ := p.Stats()
	return a, d, led.Len()
}

// stopAfter ends the stream once the expected number of transactions have come
// through. A live source never ends by itself, and this one must not linger.
type stopAfter struct {
	source.Source
	expect int
	cancel context.CancelFunc

	mu    sync.Mutex
	acked int

	// ackless drops the acknowledgement on the floor, which models the window
	// #102 is about: the ledger's durable write has completed and the
	// confirmation has not reached the socket. The process dying there leaves
	// the ledger AHEAD OF THE SLOT, and that state is the only one in which the
	// two guards on the acknowledgement path can contradict each other (#153).
	// Nothing else in this file produces it: a run that acknowledges normally
	// leaves the two in step.
	ackless bool
}

// Acknowledge is also where the run ENDS, and that is deliberate.
//
// Counting envelopes as they pass through looked equivalent and is not: the
// pipeline accepts, then acknowledges, and cancelling between the two leaves
// the last transaction durable but unconfirmed. Run 1 then ends in exactly the
// crash state the sibling test exists to construct, the slot sits one behind,
// and run 2 opens with a redelivery — which showed up here as "run 2 accepted 4
// (1 duplicate), ledger holds 14 of 15" and looked like a lost transaction.
//
// An acknowledgement is the pipeline saying it is finished with a transaction.
// That is the only point at which stopping is clean.
func (q *stopAfter) Acknowledge(ctx context.Context, pos evidence.Position) error {
	err := error(nil)
	if !q.ackless {
		err = q.Source.(source.Checkpointer).Acknowledge(ctx, pos)
	}
	q.mu.Lock()
	q.acked++
	done := q.acked >= q.expect
	q.mu.Unlock()
	if done {
		q.cancel()
	}
	return err
}

func (q *stopAfter) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	in, errs := q.Source.Envelopes(ctx)
	out := make(chan evidence.Envelope)

	go func() {
		defer close(out)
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
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, errs
}

var _ source.Checkpointer = (*stopAfter)(nil)

// THE CRASH WINDOW: the ledger is durable and the confirmation never arrived.
//
// The sibling test above restarts a process that acknowledged everything, which
// leaves the ledger and the slot in step. That is the easy half, and it does
// not exercise the interesting failure at all: reverting either fix under test
// left it passing.
//
// This is the state #102 is actually about. The ledger's fsync has completed
// and the standby status update has not reached the socket — a kill, a network
// drop, a full send buffer — so the process dies with the LEDGER AHEAD OF THE
// SLOT. On restart the server redelivers from where it still believes the
// consumer is, and the ledger legitimately holds more than the new process has
// seen.
//
// That is the only state in which the two guards on the acknowledgement path
// can contradict each other: the pipeline acknowledges what the LEDGER holds,
// the source refuses anything above what THIS PROCESS emitted, and before #153
// the first redelivered transaction was refused and the run died — leaving the
// slot exactly where it was, so the next run met the same state, for ever.
func TestLiveARestartWithTheLedgerAheadOfTheSlotRecovers(t *testing.T) {
	dsn := os.Getenv("QUELL_PG_DSN")
	if dsn == "" {
		t.Skip("QUELL_PG_DSN is not set; this test needs a PostgreSQL with wal_level=logical")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	admin, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		admin.Close(c)
	})

	holdSlotShared(t, ctx, admin)

	suffix := fmt.Sprintf("%d_%d", time.Now().UnixNano(), atomic.AddUint64(&liveSuffix, 1))
	table := "quell_crash_" + suffix
	pub := "quell_crash_pub_" + suffix
	slot := "quell_crash_slot_" + suffix

	exec := func(sql string) {
		t.Helper()
		if err := admin.Exec(ctx, sql).Close(); err != nil {
			t.Fatalf("%s: %v", strings.SplitN(sql, " ", 3)[0], err)
		}
	}

	exec(fmt.Sprintf("CREATE TABLE %s (id int primary key, note text)", table))
	exec(fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", pub, table))
	exec(fmt.Sprintf("INSERT INTO %s SELECT g, 'row ' || g FROM generate_series(1, 500) g", table))
	exec(fmt.Sprintf("SELECT pg_create_logical_replication_slot('%s', 'pgoutput')", slot))

	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		var err error
		for attempt := 0; attempt < 20; attempt++ {
			if err = admin.Exec(c, fmt.Sprintf("SELECT pg_drop_replication_slot('%s')", slot)).Close(); err == nil {
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
		if err != nil {
			t.Errorf("could not drop replication slot %s, which now pins WAL indefinitely: %v", slot, err)
		}
		if err := admin.Exec(c, fmt.Sprintf("DROP PUBLICATION IF EXISTS %s", pub)).Close(); err != nil {
			t.Errorf("could not drop publication %s: %v", pub, err)
		}
		if err := admin.Exec(c, fmt.Sprintf("DROP TABLE IF EXISTS %s", table)).Close(); err != nil {
			t.Errorf("could not drop table %s: %v", table, err)
		}
	})

	const crashed = 8
	for i := 0; i < crashed; i++ {
		lo := 1 + i*10
		exec(fmt.Sprintf("DELETE FROM %s WHERE id >= %d AND id < %d", table, lo, lo+10))
	}

	path := filepath.Join(t.TempDir(), "quell.ndjson")

	// Run 1 accepts everything durably and confirms NOTHING.
	got1, dup1, held1 := runThroughPipeline(t, ctx, dsn, slot, pub, path, crashed, true)
	if got1 != crashed || held1 != crashed {
		t.Fatalf("run 1 accepted %d and the ledger holds %d, expected %d of each", got1, held1, crashed)
	}
	if dup1 != 0 {
		t.Fatalf("run 1 saw %d duplicates on a fresh slot", dup1)
	}

	// Where the slot sits BEFORE run 2, because "it moved" is the assertion and
	// a position can only be shown to have moved against an earlier one.
	before := scalarString(t, ctx, admin, fmt.Sprintf(
		"SELECT coalesce(confirmed_flush_lsn::text, '') FROM pg_replication_slots WHERE slot_name = '%s'", slot))

	// Run 2 is an ordinary process meeting that state.
	got2, dup2, held2 := runThroughPipeline(t, ctx, dsn, slot, pub, path, crashed, false)

	// The redelivery is EXPECTED here and is the whole point: the server still
	// believes the consumer is at the start, so it sends the lot again. What
	// must not happen is the run refusing to acknowledge and dying on the first
	// one, which is what left the slot pinned for ever.
	if dup2 == 0 {
		t.Errorf("run 2 saw no duplicates, so the server did not redeliver and this test is "+
			"not exercising the state it exists for; the ledger held %d with the slot at the "+
			"beginning", crashed)
	}
	if got2 != 0 {
		t.Errorf("run 2 accepted %d transactions as NEW; every one of them was already in the "+
			"ledger and must be recognised as a duplicate, not stored twice", got2)
	}
	if held2 != crashed {
		t.Errorf("the ledger holds %d transactions, expected %d — a redelivery was stored a "+
			"second time, or evidence was lost", held2, crashed)
	}

	// AND THE SLOT MOVED — against where it was, which is the only way a
	// position can be shown to have moved.
	//
	// This asked whether confirmed_flush_lsn was "" or "0/0", and neither is
	// reachable: pg_create_logical_replication_slot SETS confirmed_flush_lsn at
	// creation, before anything has consumed a byte. Measured:
	//
	//	SELECT pg_create_logical_replication_slot('probe','pgoutput');
	//	probe | 28/23042DF8 | 28/23042DC0     <- consumed nothing
	//
	// So the assertion the whole test is staked on could not fail. Proven by
	// reverting #153's cap and letting the run reach this line: the slot sat at
	// its creation position -- exactly the defect -- and the test PASSED.
	// What was catching the regression was the helper's t.Fatalf on the
	// pipeline error, which is a different claim in a different place.
	after := scalarString(t, ctx, admin, fmt.Sprintf(
		"SELECT coalesce(confirmed_flush_lsn::text, '') FROM pg_replication_slots WHERE slot_name = '%s'", slot))
	if after == "" {
		t.Fatalf("the slot reports no confirmed_flush_lsn at all after run 2")
	}
	if after == before {
		t.Fatalf("the slot's confirmed_flush_lsn is still %s after a run that saw %d "+
			"transactions: nothing was acknowledged, so the slot is pinned and every later "+
			"run meets this same state (#153)", after, dup2)
	}

	t.Logf("crash window measured: run 1 accepted %d and confirmed nothing; run 2 saw %d "+
		"duplicates and %d new, ledger holds %d, slot moved %s -> %s",
		got1, dup2, got2, held2, before, after)
}

func scalarString(t *testing.T, ctx context.Context, c *pgconn.PgConn, sql string) string {
	t.Helper()
	res := c.ExecParams(ctx, sql, nil, nil, nil, nil).Read()
	if res.Err != nil {
		t.Fatalf("%s: %v", sql, res.Err)
	}
	if len(res.Rows) != 1 || len(res.Rows[0]) != 1 {
		t.Fatalf("%s: expected one value", sql)
	}
	if res.Rows[0][0] == nil {
		return ""
	}
	return string(res.Rows[0][0])
}

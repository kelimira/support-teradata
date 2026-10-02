package retention_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/elastio/database-monitoring-agent/internal/retention"
)

// Drives a real PostgreSQL. The unit tests cover parsing and judgement; this
// covers the one thing they cannot -- that the query returns what this package
// believes it returns, against a server that is free to disagree.
//
// QUELL_PG_DSN must point at a primary with wal_level=logical. CI supplies one
// and fails if this test skips rather than runs.
func TestLiveRetentionObservation(t *testing.T) {
	dsn := os.Getenv("QUELL_PG_DSN")
	if dsn == "" {
		t.Skip("QUELL_PG_DSN is not set; this test needs a PostgreSQL with wal_level=logical")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	admin, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	// Registered first so LIFO ordering runs it LAST, after the drops below.
	// Deferring this instead is what leaked a slot on every run of the sibling
	// test: defers run before cleanups, so every drop hit a closed connection.
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		admin.Close(c)
	})

	// This test creates a replication slot, so it must not overlap the one that
	// changes the server for everybody. See live_lock_test.go.
	holdSlotShared(t, ctx, admin)

	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000)
	slot := "quell_ret_" + suffix
	table := "quell_ret_t_" + suffix

	exec := func(sql string) {
		t.Helper()
		if err := admin.Exec(ctx, sql).Close(); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	scalar := func(sql string) string {
		t.Helper()
		res := admin.ExecParams(ctx, sql, nil, nil, nil, nil).Read()
		if res.Err != nil {
			t.Fatalf("%s: %v", sql, res.Err)
		}
		if len(res.Rows) != 1 || len(res.Rows[0]) != 1 {
			t.Fatalf("%s: expected one value", sql)
		}
		if res.Rows[0][0] == nil {
			return "\x00NULL"
		}
		return string(res.Rows[0][0])
	}

	mon, err := retention.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("retention.Connect: %v", err)
	}
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if err := mon.Close(c); err != nil {
			t.Errorf("closing the monitor: %v", err)
		}
	})

	// 1. A slot that does not exist. Checked BEFORE creating it, so the negative
	//    result cannot be an artefact of the drop.
	before, err := mon.Observe(ctx, slot)
	if err != nil {
		t.Fatalf("Observe before creation: %v", err)
	}
	if before.Exists {
		t.Fatalf("slot %q already exists; the test cannot start from a known state", slot)
	}
	if got := retention.Assess(before, 1<<30).Level; got != retention.Missing {
		t.Errorf("a non-existent slot assessed as %v, want missing", got)
	}

	// Registered BEFORE the slot is created, not after. Any failure arriving once
	// the server has already made the slot -- the deadline, a reset mid-response
	// -- leaks it otherwise, and review demonstrated exactly that. The drop is
	// written as a no-op when the slot is absent so the early registration is
	// safe even if creation never happened.
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		drop := fmt.Sprintf(
			"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '%s'", slot)
		var err error
		for attempt := 0; attempt < 20; attempt++ {
			if err = admin.Exec(c, drop).Close(); err == nil {
				return
			}
			time.Sleep(250 * time.Millisecond)
		}
		// A cleanup that cannot clean up must say so. A leaked logical slot pins
		// WAL indefinitely, which is the exact fault this package exists to warn
		// about -- leaking one from its own test would be absurd.
		t.Errorf("could not drop replication slot %s, which now pins WAL indefinitely: %v", slot, err)
	})
	exec(fmt.Sprintf("SELECT pg_create_logical_replication_slot('%s', 'pgoutput')", slot))

	// 2. A fresh slot exists, is inactive, and retains almost nothing.
	fresh, err := mon.Observe(ctx, slot)
	if err != nil {
		t.Fatalf("Observe after creation: %v", err)
	}
	if !fresh.Exists {
		t.Fatal("the slot was created and Observe says it does not exist")
	}
	if fresh.Active {
		t.Error("a slot with no client attached reported Active")
	}
	if fresh.Status != "reserved" {
		t.Errorf("wal_status = %q, want reserved for a fresh slot", fresh.Status)
	}
	if fresh.RestartLSN == 0 {
		t.Error("restart_lsn is zero on a slot the server just created")
	}
	if got := retention.Assess(fresh, 1<<30).Level; got != retention.Healthy {
		t.Errorf("a fresh slot assessed as %v, want healthy", got)
	}

	// 3. Generate WAL the slot does not consume. Retention must grow.
	exec(fmt.Sprintf("CREATE TABLE %s (id serial primary key, pad text)", table))
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if err := admin.Exec(c, fmt.Sprintf("DROP TABLE IF EXISTS %s", table)).Close(); err != nil {
			t.Errorf("could not drop table %s: %v", table, err)
		}
	})

	// HOLD restart_lsn BEHIND THE LOAD, deliberately, before writing it (#17).
	//
	// Step 5 needs restart_lsn to stay where it is while confirmed_flush_lsn
	// moves, and nothing about an idle slot guarantees that. Advancing a LOGICAL
	// slot decodes the log up to the target, and every xl_running_xacts record
	// it passes is a point the slot may move restart_lsn to: if no transaction
	// is in progress there, nothing before it is needed again. The server writes
	// one at every checkpoint and from the background writer every 15 s whenever
	// the log has moved. Land one between the load and the advance and
	// restart_lsn follows confirmed_flush_lsn to within a record of the end --
	// CI read 56 bytes held, and a CHECKPOINT placed there reproduces it on
	// every run. The server genuinely released the log; the old assertion was
	// asking it to hold something it no longer had to.
	//
	// An open transaction that has written is the thing the server cannot
	// release past: decoding must restart before its first record to see it
	// commit. So this connection writes one row and stays open across the load
	// and the advance, which pins restart_lsn before holdFrom for as long as it
	// is open -- whatever the checkpointer and background writer do meanwhile.
	holder, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect the transaction that holds restart_lsn: %v", err)
	}
	// Registered after the table's drop so it runs BEFORE it: the open
	// transaction holds a lock the drop would otherwise wait on forever.
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		holder.Close(c)
	})
	if err := holder.Exec(ctx, fmt.Sprintf(
		"BEGIN; INSERT INTO %s(pad) VALUES ('holds restart_lsn')", table)).Close(); err != nil {
		t.Fatalf("open the transaction that holds restart_lsn: %v", err)
	}
	holdFrom := scalar("SELECT pg_current_wal_lsn()::text")

	exec(fmt.Sprintf(
		"INSERT INTO %s(pad) SELECT repeat('x', 2000) FROM generate_series(1, 20000)", table))

	loaded, err := mon.Observe(ctx, slot)
	if err != nil {
		t.Fatalf("Observe after load: %v", err)
	}
	const wantAtLeast = 8 << 20 // 8 MiB; the insert writes roughly 40
	if loaded.HeldBytes < wantAtLeast {
		t.Errorf("after writing ~40 MB the slot reports %d bytes retained, want at least %d; "+
			"retention is not being measured", loaded.HeldBytes, wantAtLeast)
	}
	if loaded.HeldBytes <= fresh.HeldBytes {
		t.Errorf("retention did not grow: %d then %d", fresh.HeldBytes, loaded.HeldBytes)
	}

	// 4. The judgement responds to it.
	if got := retention.Assess(loaded, uint64(wantAtLeast)).Level; got != retention.OverBudget {
		t.Errorf("holding %d bytes against a %d budget assessed as %v, want over_budget",
			loaded.HeldBytes, wantAtLeast, got)
	}
	if got := retention.Assess(loaded, 1<<40).Level; got != retention.Healthy {
		t.Errorf("holding %d bytes against a 1 TiB budget assessed as %v, want healthy",
			loaded.HeldBytes, got)
	}

	// 5. Retention is measured from restart_lsn, and the difference is not
	//    academic. Advance the slot's CONFIRMED position past its restart
	//    position and the two readings diverge completely: measured on this
	//    server, held-from-restart was 42,841,520 bytes while held-from-confirmed
	//    was 0. A monitor reading the wrong column reports a perfectly healthy
	//    zero while the database holds 41 MB it cannot reclaim -- a vacuous check
	//    in its purest form, and the failure this whole package exists to avoid.
	//
	//    pg_replication_slot_advance is used HERE, and only here, to manufacture
	//    that divergence. In the product it is the one prohibited action: it
	//    relieves retention by discarding evidence. Setting up a state in a test
	//    is not the same as reaching for it under pressure, but the distinction
	//    is worth writing down next to the call.
	//
	//    On a disposable server, force the ordering that broke #17 on every run
	//    rather than one run in a few hundred: a CHECKPOINT writes the
	//    running_xacts record that, without the open transaction above, lets
	//    restart_lsn catch up. Gated like the invalidation test below, because
	//    CHECKPOINT needs privilege a shared development server may not grant.
	if os.Getenv("QUELL_PG_DISPOSABLE") == "1" {
		exec("CHECKPOINT")
	}
	exec(fmt.Sprintf("SELECT pg_replication_slot_advance('%s', pg_current_wal_lsn())", slot))

	// The precondition, read from the server rather than from Observe: the log
	// from before the load is still held. If this fails, the hold above did not
	// hold and the assertion below would be testing the server, not this code.
	if held := scalar(fmt.Sprintf(
		"SELECT (restart_lsn <= '%s'::pg_lsn)::text FROM pg_replication_slots WHERE slot_name = '%s'",
		holdFrom, slot)); held != "true" {
		t.Fatalf("restart_lsn moved past %s, where an open transaction should have pinned it "+
			"(server says %q); the precondition for step 5 does not hold", holdFrom, held)
	}

	advanced, err := mon.Observe(ctx, slot)
	if err != nil {
		t.Fatalf("Observe after advancing: %v", err)
	}
	if advanced.ConfirmedFlushLSN <= advanced.RestartLSN {
		t.Fatalf("the two positions did not diverge (restart=%#x confirmed=%#x); this test "+
			"cannot distinguish the columns and proves nothing",
			advanced.RestartLSN, advanced.ConfirmedFlushLSN)
	}
	if advanced.HeldBytes < wantAtLeast {
		t.Errorf("after advancing the confirmed position the slot reports %d bytes retained, "+
			"want at least %d. Retention is being measured from confirmed_flush_lsn, which "+
			"reads as zero while the server still holds everything from restart_lsn",
			advanced.HeldBytes, wantAtLeast)
	}
	// Released here rather than left to cleanup, so nothing below runs with a
	// transaction open on the server.
	if err := holder.Exec(ctx, "ROLLBACK").Close(); err != nil {
		t.Fatalf("ending the transaction that held restart_lsn: %v", err)
	}

	// 6. Cross-check what Observe RETURNED against an independent read of the
	//    same values. Without this, every assertion above is a shape assertion --
	//    not-exists, exists, grew, diverged -- and review demonstrated the
	//    consequence by replacing Observe's whole body with hardcoded numbers:
	//    the test passed, printed the design doc's headline figure, and said
	//    "live retention verified" from a function that issued zero queries.
	//    That is the sibling package's Confirm-returns-nil defect, one package
	//    over, in the test written to catch it.
	independentRestart := scalar(fmt.Sprintf(
		"SELECT restart_lsn::text FROM pg_replication_slots WHERE slot_name = '%s'", slot))
	wantRestart := fmt.Sprintf("%X/%X", uint32(advanced.RestartLSN>>32), uint32(advanced.RestartLSN))
	if independentRestart != wantRestart {
		t.Errorf("Observe reported restart_lsn %s; the server independently says %s",
			wantRestart, independentRestart)
	}

	independentHeld := scalar(fmt.Sprintf(
		"SELECT (pg_current_wal_lsn() - restart_lsn)::text FROM pg_replication_slots WHERE slot_name = '%s'", slot))
	var serverHeld uint64
	if _, err := fmt.Sscanf(independentHeld, "%d", &serverHeld); err != nil {
		t.Fatalf("independent held-bytes read %q: %v", independentHeld, err)
	}
	// Not equality: WAL is written between the two queries. A megabyte of slack
	// is far tighter than any defect this catches, and far looser than the drift
	// an idle server produces.
	drift := int64(serverHeld) - int64(advanced.HeldBytes)
	if drift < 0 {
		drift = -drift
	}
	if drift > 1<<20 {
		t.Errorf("Observe reported %d bytes held; the server independently says %d, a "+
			"difference of %d. These must describe the same slot at the same moment",
			advanced.HeldBytes, serverHeld, drift)
	}

	// wal_status, read independently. This is the lever that kills every mutation
	// that rewrites the server's own alarm -- replacing lost with reserved,
	// nulling out unreserved, hardcoding the column -- none of which any fixture
	// can see, and all of which shipped green.
	independentStatus := scalar(fmt.Sprintf(
		"SELECT wal_status FROM pg_replication_slots WHERE slot_name = '%s'", slot))
	if advanced.Status != independentStatus {
		t.Errorf("Observe reported wal_status %q; the server independently says %q",
			advanced.Status, independentStatus)
	}

	// The server setting Observe reports must be the server's actual setting --
	// the whole Unguarded judgement rests on it.
	capped := scalar("SELECT (setting::bigint >= 0)::text FROM pg_settings WHERE name = 'max_slot_wal_keep_size'")
	if want := capped == "true"; advanced.ServerCapped != want {
		t.Errorf("Observe reported ServerCapped=%v; the server says max_slot_wal_keep_size "+
			"capped=%v", advanced.ServerCapped, want)
	}

	// 7. humanBytes claims to render figures the way psql does. Check it against
	//    the real function rather than against a table of what we believe it
	//    returns -- the table was wrong, on 24 of 28 values, in a test named for
	//    the function it never called.
	//    THE BOUNDARY VALUES ARE THE POINT. This list once held ten values, all
	//    in the interior of their ranges, and the function was wrong by one at
	//    every boundary for months without this test noticing. A comparison
	//    against a real oracle only covers what it asks about.
	for _, n := range []uint64{0, 1023, 1024, 10239, 10240, 11264, 1048576,
		advanced.HeldBytes, 1073741824, 3221225472,
		// kB -> MB, from below and from above
		10485247, 10485248, 10485759, 10485760,
		// MB -> GB
		10736893951, 10736893952, 10737418239, 10737418240,
		// GB -> TB
		10994579406847, 10994579406848} {
		want := scalar(fmt.Sprintf("SELECT pg_size_pretty(%d::bigint)", n))
		if got := retention.HumanBytesForTest(n); got != want {
			t.Errorf("humanBytes(%d) = %q; pg_size_pretty on this server says %q", n, got, want)
		}
	}

	// 8. The measurement that decided the design, pinned against the live server.
	//    Conditioned on the setting rather than asserted flat, so this reports the
	//    truth on a server someone has configured rather than failing on it.
	keep := scalar("SELECT current_setting('max_slot_wal_keep_size')")
	safe := scalar(fmt.Sprintf(
		"SELECT safe_wal_size::text FROM pg_replication_slots WHERE slot_name = '%s'", slot))
	if keep == "-1" {
		if safe != "\x00NULL" {
			t.Errorf("max_slot_wal_keep_size is -1 but safe_wal_size is %q; the premise for "+
				"measuring retention from restart_lsn instead has changed and the design "+
				"comment should be revisited", safe)
		} else {
			t.Logf("safe_wal_size is NULL at max_slot_wal_keep_size=-1 (the default) while the "+
				"slot holds %d bytes -- which is why HeldBytes is computed from restart_lsn",
				loaded.HeldBytes)
		}
	} else {
		t.Logf("max_slot_wal_keep_size is %q on this server, so safe_wal_size is populated "+
			"(%q); the NULL-by-default premise is untested here", keep, safe)
	}

	// 9. A slot that reserves nothing. All three of wal_status, restart_lsn and
	//    the byte count come back NULL together -- a state this package once
	//    documented as impossible, and the only one that exercises the NULL
	//    branches against a real server. Coalescing a NULL restart_lsn to the
	//    start of WAL would report the entire history as retained.
	phys := "quell_phys_" + suffix
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		if err := admin.Exec(c, fmt.Sprintf(
			"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '%s'",
			phys)).Close(); err != nil {
			t.Errorf("could not drop physical slot %s: %v", phys, err)
		}
	})
	exec(fmt.Sprintf("SELECT pg_create_physical_replication_slot('%s', false)", phys))

	noReserve, err := mon.Observe(ctx, phys)
	if err != nil {
		t.Fatalf("Observe on a slot reserving nothing: %v", err)
	}
	if !noReserve.Exists {
		t.Error("a physical slot that reserves nothing was reported as not existing")
	}
	if noReserve.Status != "" {
		t.Errorf("wal_status = %q; the server returns NULL for a slot reserving no WAL, and "+
			"this package once claimed that was impossible", noReserve.Status)
	}
	if noReserve.RestartLSN != 0 || noReserve.HeldBytes != 0 {
		t.Errorf("restart=%#x held=%d; a slot reserving nothing must read as zero, and it must "+
			"come from the NULL rather than from coalescing to the start of WAL",
			noReserve.RestartLSN, noReserve.HeldBytes)
	}
	if got := retention.Assess(noReserve, 1<<30); got.Level != retention.Healthy {
		t.Errorf("a slot reserving nothing assessed as %v: %s", got.Level, got.Because)
	}

	t.Logf("live retention verified: fresh=%d bytes, after load=%d bytes, status=%s; "+
		"a slot reserving nothing reads null/0/0",
		fresh.HeldBytes, loaded.HeldBytes, loaded.Status)
}

// Drives a real slot to wal_status=lost, so the alarm branches are exercised by
// a SERVER rather than by a fixture.
//
// Review's sharpest structural finding: no test in this package had ever seen a
// real PostgreSQL say lost or unreserved, so a query that never read wal_status
// at all shipped green. Mutants that rewrote the server's data-loss alarm into
// "reserved" -- replace(wal_status,'lost','reserved'), and hardcoding the column
// -- all survived. That is the confirmed_flush_lsn defect again, one column over.
//
// GATED, and deliberately so. It sets max_slot_wal_keep_size server-wide, which
// can invalidate EVERY OTHER SLOT on the server -- including ones belonging to
// somebody else's work on a shared development database. QUELL_PG_DISPOSABLE
// asserts the caller owns the whole server. CI sets it because CI builds a
// throwaway container; a developer pointing at a shared database gets a skip,
// and the CI guard turns that skip into a failure if the variable ever goes
// missing there.
func TestLiveSlotInvalidationIsReportedAsLost(t *testing.T) {
	dsn := os.Getenv("QUELL_PG_DSN")
	if dsn == "" {
		t.Skip("QUELL_PG_DSN is not set; this test needs a PostgreSQL with wal_level=logical")
	}
	if os.Getenv("QUELL_PG_DISPOSABLE") != "1" {
		t.Skip("QUELL_PG_DISPOSABLE is not 1; this test changes a server-wide setting and " +
			"can invalidate slots belonging to other work")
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

	// THIS IS THE TEST EVERYTHING ELSE IS BEING PROTECTED FROM.
	//
	// It sets max_slot_wal_keep_size server-wide and churns WAL until a slot is
	// invalidated, which invalidates every slot behind the cap and terminates
	// the walsender of any that are active — in any package, in any concurrent
	// test. The exclusive lock waits for every slot-holding test to finish and
	// keeps them out until this one is done. See live_lock_test.go.
	holdSlotExclusive(t, ctx, admin)

	exec := func(sql string) {
		t.Helper()
		if err := admin.Exec(ctx, sql).Close(); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	scalar := func(sql string) string {
		t.Helper()
		res := admin.ExecParams(ctx, sql, nil, nil, nil, nil).Read()
		if res.Err != nil {
			t.Fatalf("%s: %v", sql, res.Err)
		}
		if len(res.Rows) != 1 || len(res.Rows[0]) != 1 || res.Rows[0][0] == nil {
			return ""
		}
		return string(res.Rows[0][0])
	}

	// Restore the setting FIRST-registered so it runs LAST, and verify it took --
	// leaving a server capped at zero would quietly break every later run.
	before := scalar("SELECT setting FROM pg_settings WHERE name = 'max_slot_wal_keep_size'")
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		// Two separate round trips. Sent together they form an implicit
		// transaction block, and ALTER SYSTEM refuses to run inside one --
		// which this cleanup reported rather than swallowed, so the test failed
		// loudly instead of quietly leaving a server capped at zero.
		if err := admin.Exec(c, "ALTER SYSTEM RESET max_slot_wal_keep_size").Close(); err != nil {
			t.Errorf("could not reset max_slot_wal_keep_size, which is still capped: %v", err)
			return
		}
		if err := admin.Exec(c, "SELECT pg_reload_conf()").Close(); err != nil {
			t.Errorf("reset max_slot_wal_keep_size but could not reload the config: %v", err)
			return
		}
		time.Sleep(500 * time.Millisecond)
		res := admin.ExecParams(c, "SELECT setting FROM pg_settings WHERE name = 'max_slot_wal_keep_size'",
			nil, nil, nil, nil).Read()
		if res.Err == nil && len(res.Rows) == 1 && string(res.Rows[0][0]) != before {
			t.Errorf("max_slot_wal_keep_size is %q after cleanup, was %q before",
				res.Rows[0][0], before)
		}
	})

	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000)
	slot := "quell_lost_" + suffix
	table := "quell_lost_t_" + suffix

	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		if err := admin.Exec(c, fmt.Sprintf(
			"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '%s'",
			slot)).Close(); err != nil {
			t.Errorf("could not drop slot %s: %v", slot, err)
		}
		if err := admin.Exec(c, fmt.Sprintf("DROP TABLE IF EXISTS %s", table)).Close(); err != nil {
			t.Errorf("could not drop table %s: %v", table, err)
		}
	})

	exec(fmt.Sprintf("SELECT pg_create_logical_replication_slot('%s', 'pgoutput')", slot))

	// A slot whose name EXTENDS the one under test. Matching the name as a prefix
	// rather than exactly would silently report this one's numbers instead --
	// a mutation that survives against any test whose slot name is unique.
	decoy := slot + "_decoy"
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		if err := admin.Exec(c, fmt.Sprintf(
			"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '%s'",
			decoy)).Close(); err != nil {
			t.Errorf("could not drop decoy slot %s: %v", decoy, err)
		}
	})
	exec(fmt.Sprintf("SELECT pg_create_logical_replication_slot('%s', 'pgoutput')", decoy))

	mon, err := retention.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("retention.Connect: %v", err)
	}
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if err := mon.Close(c); err != nil {
			t.Errorf("closing the monitor: %v", err)
		}
	})

	// A SMALL cap rather than zero, deliberately. At zero the slot is invalidated
	// at the first checkpoint and goes straight to lost, so `unreserved` is never
	// observable -- and a mutation that erases the unreserved alarm survives,
	// because the test simply waits for lost instead. A non-zero cap makes the
	// slot linger in unreserved until a checkpoint removes the log, so both
	// alarms can be driven by the server and checked.
	exec("ALTER SYSTEM SET max_slot_wal_keep_size = '32MB'")
	exec("SELECT pg_reload_conf()")

	// With a cap set, the server's verdict is a real ceiling -- which is the
	// state Unguarded exists to distinguish from this one.
	//
	// Polled, not asserted immediately. pg_reload_conf() signals the postmaster
	// and returns; each backend picks the new value up when it next processes
	// signals, so the monitor's own connection can still report the old setting.
	// Asserting instantly passed on a local machine and failed in CI, which is
	// the correct way round for a race to be found but not a reason to weaken
	// the assertion -- the property is that the setting PROPAGATES, so the test
	// waits for propagation and still fails if it never happens.
	var capped retention.Observation
	deadline := time.Now().Add(20 * time.Second)
	for {
		capped, err = mon.Observe(ctx, slot)
		if err != nil {
			t.Fatalf("Observe after capping: %v", err)
		}
		if capped.ServerCapped || time.Now().After(deadline) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !capped.ServerCapped {
		t.Fatalf("ServerCapped is still false 20s after setting max_slot_wal_keep_size; the " +
			"Unguarded judgement rests on this field reflecting the server")
	}

	exec(fmt.Sprintf("CREATE TABLE %s (id serial primary key, pad text)", table))

	// crossCheck reads the server's own wal_status and asserts Observe agrees.
	// Run on EVERY observation: checking only a terminal state let a mutant that
	// erased the unreserved alarm survive, because the loop just kept going.
	crossCheck := func(o retention.Observation) string {
		t.Helper()
		live := scalar(fmt.Sprintf(
			"SELECT coalesce(wal_status, '') FROM pg_replication_slots WHERE slot_name = '%s'", slot))
		if o.Status != live {
			t.Fatalf("Observe reported wal_status %q while the server says %q; the alarm this "+
				"package relays is not the alarm the server raised", o.Status, live)
		}
		return live
	}

	// Phase 1: outrun the cap WITHOUT checkpointing. The log is still on disk, so
	// the server says unreserved rather than lost.
	var unreserved retention.Observation
	deadline = time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		exec(fmt.Sprintf(
			"INSERT INTO %s(pad) SELECT repeat('x', 2000) FROM generate_series(1, 20000)", table))
		exec("SELECT pg_switch_wal()")

		unreserved, err = mon.Observe(ctx, slot)
		if err != nil {
			t.Fatalf("Observe: %v", err)
		}
		if crossCheck(unreserved) == "unreserved" {
			break
		}
	}
	if unreserved.Status != "unreserved" {
		t.Fatalf("the slot never reached wal_status=unreserved (last %q); the at-risk branch "+
			"is not being exercised by a server", unreserved.Status)
	}
	if got := retention.Assess(unreserved, 1<<40); got.Level != retention.AtRisk {
		t.Errorf("a server-reported unreserved slot assessed as %v, want at_risk: %s",
			got.Level, got.Because)
	}

	// Phase 2: checkpoint, which actually removes the log the slot needed.
	var final retention.Observation
	deadline = time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		exec("CHECKPOINT")
		exec("CHECKPOINT")

		final, err = mon.Observe(ctx, slot)
		if err != nil {
			t.Fatalf("Observe: %v", err)
		}
		if crossCheck(final) == "lost" {
			break
		}
		exec(fmt.Sprintf(
			"INSERT INTO %s(pad) SELECT repeat('x', 2000) FROM generate_series(1, 20000)", table))
		exec("SELECT pg_switch_wal()")
	}
	if final.Status != "lost" {
		t.Fatalf("the slot never reached wal_status=lost (last %q); the data-loss branch is "+
			"not being exercised by a server", final.Status)
	}

	a := retention.Assess(final, 1<<40) // a budget so large only the server can raise anything
	if a.Level != retention.Lost {
		t.Errorf("a server-reported lost slot assessed as %v, want lost", a.Level)
	}
	if !strings.Contains(a.Because, "lost") {
		t.Errorf("the reason does not name the server's own verdict: %q", a.Because)
	}

	t.Logf("server-driven alarms verified: unreserved -> at_risk, lost -> lost")
}

package retention_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// SERIALISING THE ONE TEST THAT CHANGES THE SERVER.
//
// TestLiveSlotInvalidationIsReportedAsLost sets max_slot_wal_keep_size for the
// WHOLE SERVER and then churns WAL until a slot is invalidated. That is correct
// for what it proves -- the server's own `unreserved` and `lost` verdicts
// cannot be driven any other way -- but invalidation is not scoped to its slot.
// PostgreSQL invalidates every slot that has fallen behind the cap and
// TERMINATES THE WALSENDER of any that are active:
//
//	FATAL: terminating connection due to administrator command (SQLSTATE 57P01)
//
// `go test ./...` runs packages concurrently, so any live test elsewhere
// holding a replication connection at that moment is killed mid-stream. It
// broke three tests before this existed, each time looking like a PostgreSQL
// problem rather than like the test that caused it, and each time the repair
// was to make the victim faster -- which narrows the window and never closes
// it. It also cost a live reconnect test that could not be written at all,
// because that one must hold a slot across a deliberate termination (#150).
//
// A POSTGRESQL ADVISORY LOCK, rather than `-p 1` or a second container. It
// serialises exactly what needs serialising and nothing else: it is held only
// while a test is genuinely exposed, it works across packages and processes
// without touching the workflow, and it costs no wall-clock except under real
// contention. Serialising every package would pay that cost on every push to
// protect a few seconds of exposure.
//
// The same pair exists in internal/replication and cmd/quell-stream.
// DUPLICATED RATHER THAN EXTRACTED: three copies of a dozen lines is cheaper
// than a package existing only so tests can talk to each other. A fourth
// copy is the trigger to extract, not this one.
const liveSlotLockKey = 0x7175656c6c // "quell"

// holdSlotShared blocks until no server-wide change is in progress, then holds
// a shared lock for the rest of the test. EVERY live test that keeps a
// replication connection open must call it.
//
// The lock lives on the session, so it is released when this connection closes
// -- including when the test panics or the process dies, which a lock table of
// our own would not survive.
func holdSlotShared(t *testing.T, ctx context.Context, c *pgconn.PgConn) {
	t.Helper()
	lockOrFail(t, ctx, c, "pg_advisory_lock_shared", "shared")
}

// holdSlotExclusive blocks until every slot-holding test has finished, then
// keeps the lock for the rest of the test. Only a test that changes the server
// for everybody calls this.
func holdSlotExclusive(t *testing.T, ctx context.Context, c *pgconn.PgConn) {
	t.Helper()
	lockOrFail(t, ctx, c, "pg_advisory_lock", "exclusive")
}

func lockOrFail(t *testing.T, ctx context.Context, c *pgconn.PgConn, fn, kind string) {
	t.Helper()
	// A deadline, because a lock that never arrives must fail loudly rather
	// than hang until the suite's own timeout kills it with no explanation.
	wait, stop := context.WithTimeout(ctx, 90*time.Second)
	defer stop()

	sql := fmt.Sprintf("SELECT %s(%d)", fn, liveSlotLockKey)
	if err := c.Exec(wait, sql).Close(); err != nil {
		t.Fatalf("taking the %s live-slot lock: %v\n"+
			"Live tests coordinate through this lock because one of them changes "+
			"max_slot_wal_keep_size for the whole server and invalidates every slot on it.", kind, err)
	}
}

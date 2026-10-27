package agent_test

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/elastio/database-monitoring-agent/internal/agent"
	"github.com/elastio/database-monitoring-agent/internal/window"
)

// liveDatabase is a table, a publication on it and a logical slot, on the
// server QUELL_PG_DSN names, removed when the test ends.
type liveDatabase struct {
	dsn, table, pub, slot string
	// unpublished is a table outside the publication: writing to it moves
	// the server's log without sending the stream anything.
	unpublished string
	admin       *pgconn.PgConn
}

func openLiveDatabase(t *testing.T, ctx context.Context) *liveDatabase {
	t.Helper()
	dsn := os.Getenv("QUELL_PG_DSN")
	if dsn == "" {
		t.Skip("QUELL_PG_DSN is not set; this test needs a PostgreSQL with wal_level=logical")
	}
	if u, err := url.Parse(dsn); err == nil && u.Query().Get("sslmode") == "" {
		// Append rather than re-encode: libpq reads "+" in a query value
		// literally, which a round trip through url.Values would not keep.
		u.RawQuery = strings.TrimPrefix(u.RawQuery+"&sslmode=disable", "&")
		dsn = u.String()
	}
	admin, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		admin.Close(c)
	})
	lock, stop := context.WithTimeout(ctx, 90*time.Second)
	defer stop()
	if err := admin.Exec(lock, fmt.Sprintf("SELECT pg_advisory_lock_shared(%d)", liveSlotLockKey)).Close(); err != nil {
		t.Fatalf("taking the shared live-slot lock: %v", err)
	}
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	db := &liveDatabase{dsn: dsn, admin: admin,
		table: "quell_restart_" + suffix, unpublished: "quell_restart_other_" + suffix, pub: "quell_restart_pub_" + suffix, slot: "quell_restart_slot_" + suffix}
	db.exec(t, ctx, fmt.Sprintf("CREATE TABLE %s (id int primary key, note text)", db.table))
	db.exec(t, ctx, fmt.Sprintf("CREATE TABLE %s (id int)", db.unpublished))
	db.exec(t, ctx, fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", db.pub, db.table))
	db.exec(t, ctx, fmt.Sprintf("INSERT INTO %s SELECT g, 'r' || g FROM generate_series(1, 500) g", db.table))
	db.exec(t, ctx, fmt.Sprintf("ANALYZE %s", db.table))
	db.exec(t, ctx, fmt.Sprintf("SELECT pg_create_logical_replication_slot('%s', 'pgoutput')", db.slot))
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		var err error
		for attempt := 0; attempt < 20; attempt++ {
			if err = admin.Exec(c, fmt.Sprintf("SELECT pg_drop_replication_slot('%s')", db.slot)).Close(); err == nil {
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
		if err != nil {
			t.Errorf("could not drop replication slot %s, which now pins WAL indefinitely: %v", db.slot, err)
		}
		_ = admin.Exec(c, fmt.Sprintf("DROP PUBLICATION IF EXISTS %s", db.pub)).Close()
		_ = admin.Exec(c, fmt.Sprintf("DROP TABLE IF EXISTS %s, %s", db.table, db.unpublished)).Close()
	})
	return db
}

func (db *liveDatabase) exec(t *testing.T, ctx context.Context, sql string) {
	t.Helper()
	if err := db.admin.Exec(ctx, sql).Close(); err != nil {
		t.Fatalf("%s: %v", strings.SplitN(sql, " ", 3)[0], err)
	}
}

// lsns reads one row of LSNs, in the order the query names them.
func (db *liveDatabase) lsns(t *testing.T, ctx context.Context, sql string) []uint64 {
	t.Helper()
	res := db.admin.ExecParams(ctx, sql, [][]byte{[]byte(db.slot)}, nil, nil, nil).Read()
	if res.Err != nil {
		t.Fatalf("%s: %v", sql, res.Err)
	}
	if len(res.Rows) != 1 {
		return nil
	}
	out := make([]uint64, len(res.Rows[0]))
	for i, v := range res.Rows[0] {
		if v != nil {
			out[i] = parseLSN(t, string(v))
		}
	}
	return out
}

// runLive starts an agent against db and returns a function that stops it and
// waits for it to return.
func runLive(t *testing.T, ctx context.Context, db *liveDatabase, server *fakeServer, ledger string, policy window.Policy, iv agent.Intervals, name string) func() {
	t.Helper()
	runCtx, stopRun := context.WithCancel(ctx)
	done := make(chan error, 1)
	logger := log.New(io.Discard, "", 0)
	if testing.Verbose() {
		logger = log.New(os.Stderr, name+": ", log.Lmicroseconds)
	}
	go func() {
		done <- agent.Run(runCtx, agent.Config{
			ServerURL: server.URL, APIKey: server.token, DatabaseURL: db.dsn,
			Slot: db.slot, Publication: db.pub, LedgerPath: ledger,
			AgentVersion: "live-test", Policy: policy, Intervals: iv, Log: logger,
		})
	}()
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		stopRun()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("%s: Run returned %v", name, err)
			}
		case <-time.After(20 * time.Second):
			t.Errorf("%s: Run did not return after cancellation", name)
		}
	}
	t.Cleanup(stop)
	return stop
}

// #21, AGAINST A REAL WALSENDER. An agent is replaced and its successor
// opens the same ledger against a database that commits nothing more for the
// publication, while the server goes on writing write-ahead log of its own
// (RDS writes 64 MB every five minutes on an idle instance). The successor
// must let the slot confirm everything written before it started -- held
// write-ahead log back to near zero within the idle period plus one sample
// interval -- with no write from this test after the restart.
//
// Two shapes, because the issue described the first and the server's records
// show orders-uat was in the second both times: a window still open in the
// ledger when the task was replaced, and a ledger the server had accepted
// every window of, whose slot the predecessor had already advanced past the
// ledger's end, so the successor is sent nothing at all. See
// docs/design/agent.md, "A restart with a window open", for what these runs
// established, including against the RDS instance itself
// (QUELL_LIVE_PRODUCTION_TIMING=1).
func TestLiveARestartedAgentClosesTheWindowItCarriedWithoutAWrite(t *testing.T) {
	restartAgainstAnIdleDatabase(t, true)
}

func TestLiveARestartedAgentAdvancesAnIdleSlotWithoutAWrite(t *testing.T) {
	restartAgainstAnIdleDatabase(t, false)
}

func restartAgainstAnIdleDatabase(t *testing.T, carried bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	db := openLiveDatabase(t, ctx)

	policy := window.DefaultPolicy()
	policy.Idle = 2 * time.Second
	// Keepalive is the production default. The status interval the stream
	// keeps with the server is its own (a third of wal_sender_timeout, at
	// most ten seconds), and the agent never sees a keepalive more often.
	iv := agent.Intervals{Tick: 100 * time.Millisecond, Observe: time.Second, Keepalive: time.Minute, Heartbeat: 200 * time.Millisecond}
	if os.Getenv("QUELL_LIVE_PRODUCTION_TIMING") == "1" {
		// For a run against a real deployment's database: the intervals
		// a deployed agent has, at the cost of a few minutes.
		policy.Idle = time.Minute
		iv = agent.Intervals{Tick: 5 * time.Second, Observe: time.Minute, Keepalive: time.Minute, Heartbeat: time.Second}
	}
	ledger := filepath.Join(t.TempDir(), "ledger")
	confirmed := func() uint64 {
		row := db.lsns(t, ctx, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1")
		if len(row) == 0 {
			return 0
		}
		return row[0]
	}
	current := func() uint64 {
		return db.lsns(t, ctx, "SELECT pg_current_wal_lsn()::text WHERE $1::text IS NOT NULL")[0]
	}

	// The first agent reads an ordinary update into its ledger (benign, so a
	// run against a monitored database raises nothing there) and offers the
	// window. Refused, it is still open when the task is replaced; accepted,
	// the slot is advanced past it before the task is replaced.
	server := newFakeServer()
	defer server.Close()
	server.set(func(s *fakeServer) { s.holdWindow = carried })
	stopFirst := runLive(t, ctx, db, server, ledger, policy, iv, "first")
	waitLong(t, time.Minute, "registration", func() int { return len(server.snapshot().agents) }, func(n int) bool { return n == 1 })
	db.exec(t, ctx, fmt.Sprintf("UPDATE %s SET note = note || '.' WHERE id <= 10", db.table))
	if carried {
		waitLong(t, 3*time.Minute, "the window to be offered and refused", func() int { return server.snapshot().windowTries }, func(n int) bool { return n >= 1 })
	} else {
		waitLong(t, 3*time.Minute, "the window to be accepted", func() int { return len(server.snapshot().windows) }, func(n int) bool { return n == 1 })
		mark := current()
		waitLong(t, 3*time.Minute, "the first agent to advance the idle slot past the window", confirmed, func(c uint64) bool { return c >= mark })
	}
	stopFirst()
	accepted := len(server.snapshot().windows)

	// While no agent runs, the server writes log that holds nothing for the
	// publication, as a managed database's housekeeping does. After this
	// line nothing is written by the test.
	db.exec(t, ctx, fmt.Sprintf("INSERT INTO %s SELECT g FROM generate_series(1, 2000) g", db.unpublished))
	end := current()
	server.set(func(s *fakeServer) { s.holdWindow = false })
	started := time.Now()
	runLive(t, ctx, db, server, ledger, policy, iv, "successor")

	// Held is what the issue measured and what max_slot_wal_keep_size is
	// measured against: pg_current_wal_lsn() - restart_lsn. The slot has
	// released everything written before the restart once restart_lsn is
	// past it; what the server writes afterwards (autovacuum, after the
	// gap's insert) is held only until the next running-transactions record,
	// as on any healthy slot, so the test asks for the first and reports the
	// second. restart_lsn moves only to such a record decoded below the
	// confirmed position, and PostgreSQL logs one at most every 15 s
	// (LOG_SNAPSHOT_INTERVAL_MS) after the log moved.
	//
	// Within the idle period and one sample interval of the successor
	// starting, plus the time to connect, that 15 s, and one status
	// interval (at most 10 s) for the confirmation that applies it, then
	// the same again, because the record logged first can precede the gap's
	// last write. Measured at 2-35 s over 20 runs under -race.
	budget := policy.Idle + iv.Observe + 60*time.Second
	var got, restart, held uint64
	for deadline := started.Add(budget); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		row := db.lsns(t, ctx, "SELECT confirmed_flush_lsn::text, restart_lsn::text, pg_current_wal_lsn()::text FROM pg_replication_slots WHERE slot_name = $1")
		if len(row) == 3 {
			got, restart, held = row[0], row[1], row[2]-row[1]
			if got >= end && restart >= end {
				break
			}
		}
	}
	if got < end || restart < end {
		t.Fatalf("%s after the restart the slot confirms %X and restarts from %X, holding %d bytes; the database stopped "+
			"writing at %X (windows accepted since the restart: %d): an idle database's slot holds its log until it is lost",
			budget, got, restart, held, end, len(server.snapshot().windows)-accepted)
	}
	t.Logf("the slot confirmed %X and restarts from %X, past %X, holding %d bytes, %s after the restart",
		got, restart, end, held, time.Since(started).Round(time.Millisecond))
	if carried {
		if n := len(server.snapshot().windows); n != 1 {
			t.Errorf("the server accepted %d windows, want the carried one", n)
		}
	} else if n := len(server.snapshot().windows); n != accepted {
		t.Errorf("the server accepted %d more windows after the restart, with nothing committed", n-accepted)
	}
}

// waitLong is waitFor with a deadline of the caller's choosing, for the
// steps a real server paces.
func waitLong[T any](t *testing.T, limit time.Duration, what string, get func() T, ok func(T) bool) T {
	t.Helper()
	deadline := time.Now().Add(limit)
	for {
		v := get()
		if ok(v) {
			return v
		}
		if time.Now().After(deadline) {
			t.Fatalf("waited %s for %s", limit, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

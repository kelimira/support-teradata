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
	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/window"
)

// liveSlotLockKey is the advisory lock every slot-holding live test in this
// repository takes shared, because one of them changes max_slot_wal_keep_size
// for the whole server and invalidates every slot on it.
const liveSlotLockKey = 0x7175656c6c // "quell"

// THE WHOLE AGENT AGAINST A REAL SERVER. The unit tests prove the pieces with
// a scripted stream. This proves the wiring that only a real walsender can
// exercise: IDENTIFY_SYSTEM, START_REPLICATION on a real slot, pgoutput
// decoding, the size sample off pg_class, and the acknowledgement reaching
// pg_replication_slots.confirmed_flush_lsn only after the fake server accepts
// the window.
func TestLiveAMassDeleteIsReportedAndTheSlotAdvances(t *testing.T) {
	dsn := os.Getenv("QUELL_PG_DSN")
	if dsn == "" {
		t.Skip("QUELL_PG_DSN is not set; this test needs a PostgreSQL with wal_level=logical")
	}
	// The agent defaults to verify-full; a test server has no certificate.
	if u, err := url.Parse(dsn); err == nil && u.Query().Get("sslmode") == "" {
		// Append rather than re-encode: libpq reads "+" in a query value
		// literally, which a round trip through url.Values would not keep.
		u.RawQuery = strings.TrimPrefix(u.RawQuery+"&sslmode=disable", "&")
		dsn = u.String()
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
	lock, stop := context.WithTimeout(ctx, 90*time.Second)
	defer stop()
	if err := admin.Exec(lock, fmt.Sprintf("SELECT pg_advisory_lock_shared(%d)", liveSlotLockKey)).Close(); err != nil {
		t.Fatalf("taking the shared live-slot lock: %v", err)
	}

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	table := "quell_agent_" + suffix
	pub := "quell_agent_pub_" + suffix
	slot := "quell_agent_slot_" + suffix
	exec := func(sql string) {
		t.Helper()
		if err := admin.Exec(ctx, sql).Close(); err != nil {
			t.Fatalf("%s: %v", strings.SplitN(sql, " ", 3)[0], err)
		}
	}
	exec(fmt.Sprintf("CREATE TABLE %s (id int primary key, note text)", table))
	exec(fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", pub, table))
	exec(fmt.Sprintf("INSERT INTO %s SELECT g, 'r' || g FROM generate_series(1, 2000) g", table))
	exec(fmt.Sprintf("ANALYZE %s", table))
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
		_ = admin.Exec(c, fmt.Sprintf("DROP PUBLICATION IF EXISTS %s", pub)).Close()
		_ = admin.Exec(c, fmt.Sprintf("DROP TABLE IF EXISTS %s", table)).Close()
	})

	server := newFakeServer()
	defer server.Close()
	policy := window.DefaultPolicy()
	policy.Idle = 500 * time.Millisecond
	runCtx, stopRun := context.WithCancel(ctx)
	done := make(chan error, 1)
	logger := log.New(io.Discard, "", 0)
	if testing.Verbose() {
		logger = log.New(os.Stderr, "agent: ", log.Lmicroseconds)
	}
	go func() {
		done <- agent.Run(runCtx, agent.Config{
			ServerURL: server.URL, APIKey: server.token, DatabaseURL: dsn,
			Slot: slot, Publication: pub, LedgerPath: filepath.Join(t.TempDir(), "ledger"),
			AgentVersion: "live-test", Policy: policy,
			Intervals: agent.Intervals{Tick: 100 * time.Millisecond, Observe: 200 * time.Millisecond, Keepalive: time.Minute, Heartbeat: 200 * time.Millisecond},
			Log:       logger,
		})
	}()
	t.Cleanup(func() {
		stopRun()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run returned %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Error("Run did not return after cancellation")
		}
	})

	waitFor(t, "registration", func() int { return len(server.snapshot().agents) }, func(n int) bool { return n == 1 })
	reg := server.snapshot()
	for _, r := range reg.agents {
		if r.SystemIdentifier == "" || r.Lineage == "" || r.ServerVersion == "" || r.Slot != slot {
			t.Errorf("registration is incomplete: %+v", r)
		}
	}

	// An ordinary write first, judged in its own window: the transaction a
	// restore that undoes the delete would stop at.
	exec(fmt.Sprintf("INSERT INTO %s VALUES (2001, 'before')", table))
	windows := waitFor(t, "the insert's window", func() []protocol.JudgedWindow { return server.snapshot().windows }, func(w []protocol.JudgedWindow) bool { return len(w) >= 1 })
	before := windows[0]
	if before.Commits != nil {
		t.Errorf("a window with nothing raised sent %d commits", len(before.Commits))
	}

	// Ninety per cent of the table, in one transaction.
	exec(fmt.Sprintf("DELETE FROM %s WHERE id <= 1800", table))

	windows = waitFor(t, "a judged window", func() []protocol.JudgedWindow { return server.snapshot().windows }, func(w []protocol.JudgedWindow) bool { return len(w) >= 2 })
	win := windows[1]
	found := false
	for _, f := range win.Findings {
		if f.Detector == rules.DetectorBulkDeletion && f.Verdict == rules.VerdictFinding {
			found = true
		}
	}
	if !found {
		t.Errorf("no bulk-deletion finding: %+v", win.Findings)
	}
	if win.Transactions != 1 || len(win.Relations) != 1 || win.Relations[0].Deleted != 1800 {
		t.Errorf("window = %d transactions, relations %+v; want one transaction deleting 1800 rows", win.Transactions, win.Relations)
	}

	// The delete opened its window, so the commit before it is the insert
	// window's last, read back from the agent's ledger with its xid and time.
	var observed *rules.Observed
	for _, f := range win.Findings {
		if f.Detector == rules.DetectorBulkDeletion {
			observed = f.Observed
		}
	}
	if observed == nil || observed.LastCommitBefore == nil {
		t.Fatalf("no last commit before on the delete: %+v", observed)
	}
	if p := observed.LastCommitBefore; p.CommitPosition != before.To.Raw || p.TransactionRef == "" || p.CommitTime == "" {
		t.Errorf("last commit before = %+v, want the insert at %s with its transaction id and time", *p, before.To.Raw)
	}
	if n := observed.TransactionsAfterLastCommitBefore; n == nil || *n != 1 {
		t.Errorf("transactions after the last commit before = %v, want 1", n)
	}
	if len(win.Commits) != 1 || !win.Commits[0].Destructive || win.Commits[0].Commit != win.To ||
		len(win.Commits[0].Relations) != 1 || win.Commits[0].Relations[0].Deleted != 1800 {
		t.Errorf("commits = %+v, want the one destructive delete of 1800 rows", win.Commits)
	}

	// Real keepalives carry the primary's clock, so the heartbeat reports lag.
	waitFor(t, "a heartbeat reporting lag", func() *float64 {
		hb := server.snapshot().heartbeats
		if len(hb) == 0 || hb[len(hb)-1].Stream == nil {
			return nil
		}
		return hb[len(hb)-1].Stream.LagSeconds
	}, func(lag *float64) bool { return lag != nil && *lag >= 0 && *lag < 60 })

	// The slot follows the accepted window, and not before: the server's
	// confirmed position reaches the window's end.
	confirmed := func() uint64 {
		res := admin.ExecParams(ctx, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
			[][]byte{[]byte(slot)}, nil, nil, nil).Read()
		if res.Err != nil || len(res.Rows) != 1 || res.Rows[0][0] == nil {
			return 0
		}
		return parseLSN(t, string(res.Rows[0][0]))
	}
	waitFor(t, "the slot to reach the window's end", confirmed, func(c uint64) bool { return c >= win.To.Ordinal })

	if len(server.snapshot().retention) == 0 {
		t.Error("no retention observation reached the server")
	}
	if gaps := server.snapshot().gaps; len(gaps) != 0 {
		t.Errorf("a healthy slot opened a gap: %+v", gaps)
	}
}

func parseLSN(t *testing.T, s string) uint64 {
	t.Helper()
	var hi, lo uint64
	if _, err := fmt.Sscanf(s, "%X/%X", &hi, &lo); err != nil {
		t.Fatalf("parsing lsn %q: %v", s, err)
	}
	return hi<<32 | lo
}

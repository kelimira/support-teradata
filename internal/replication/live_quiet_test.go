package replication_test

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/elastio/database-monitoring-agent/internal/replication"
)

// A stream on a database nobody writes to, against a real walsender. Two
// things must hold, and both failed on orders-uat on 2026-10-01:
//
//   - The server keeps talking once everything is confirmed. The connection sends a status update well
//     inside wal_sender_timeout, and a walsender pings only a client that has
//     gone quiet, so unless the update asks for an answer the server says
//     nothing until its log moves and lastHeard goes stale on a healthy stream.
//   - CaughtUp is set. It is what lets an agent restarted with a window open
//     close that window on a quiet database rather than holding it, and the
//     slot with it, until the server invalidates the slot.
//
// wal_sender_timeout is pinned at PostgreSQL's default, 60s, where the status
// interval is its 10s cap and the server, which pings at half the timeout,
// never needs to. A short timeout would not test this: the interval is a third
// of it, sent up to half again late, which lands on the server's own ping and
// lets it speak whether or not it was asked. Measured: at 3s this test passed
// with the reply request removed.
func TestLiveAQuietStreamCatchesUpAndKeepsHearingTheServer(t *testing.T) {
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
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		admin.Close(c)
	})
	holdSlotShared(t, ctx, admin)

	suffix := fmt.Sprintf("%d_%d", time.Now().UnixNano(), atomic.AddUint64(&liveSuffix, 1))
	table, pub, slot := "quell_quiet_"+suffix, "quell_qpub_"+suffix, "quell_qslot_"+suffix
	for _, sql := range []string{
		fmt.Sprintf("CREATE TABLE %s (id int primary key)", table),
		fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", pub, table),
		fmt.Sprintf("SELECT pg_create_logical_replication_slot('%s', 'pgoutput')", slot),
	} {
		if err := admin.Exec(ctx, sql).Close(); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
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
		for _, sql := range []string{"DROP PUBLICATION IF EXISTS " + pub, "DROP TABLE IF EXISTS " + table} {
			if err := admin.Exec(c, sql).Close(); err != nil {
				t.Errorf("%s: %v", sql, err)
			}
		}
	})

	cfg, err := pgconn.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = map[string]string{}
	}
	cfg.RuntimeParams["wal_sender_timeout"] = "60s"
	conn, err := replication.Connect(ctx, replication.Options{Config: cfg, Slot: slot, Publication: pub})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()
	// As the agent runs it on a quiet database: nothing in flight, so each
	// keepalive's position is confirmed. That is the state that silenced the
	// server -- a walsender keeps pinging while the client reports less than
	// it has sent, and stops once the client has confirmed all of it.
	conn.SetSettled(func() bool { return true })

	// Nothing is written, so Next only consumes keepalives until cancelled.
	read, stopReading := context.WithCancel(ctx)
	reading := make(chan error, 1)
	go func() { _, err := conn.Next(read); reading <- err }()
	defer func() { stopReading(); <-reading }()

	wait := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(40 * time.Second)
		for !cond() {
			select {
			case err := <-reading:
				t.Fatalf("the stream ended while waiting for %s: %v", what, err)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("waited 40s for %s", what)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	wait("the stream to catch up", func() bool { return !conn.CaughtUp().IsZero() })
	wait("the slot to be confirmed up to the server's log", func() bool {
		res := admin.ExecParams(ctx, "SELECT confirmed_flush_lsn >= pg_current_wal_flush_lsn() FROM pg_replication_slots WHERE slot_name = $1",
			[][]byte{[]byte(slot)}, nil, nil, nil).Read()
		return res.Err == nil && len(res.Rows) == 1 && string(res.Rows[0][0]) == "t"
	})
	time.Sleep(time.Second) // past any keepalive already in flight

	// The server must speak with nothing to say: heard twice running while its
	// log stood still. Unasked, a walsender whose client has confirmed all it
	// sent speaks only when its log moves -- on this test server every 10-20s
	// from background activity, which is why "heard again within N seconds"
	// passed with the reply request removed, and on RDS every few minutes,
	// which is why orders-uat read degraded. Each hearing is paired with the
	// server's log position, read on the admin connection.
	walNow := func() string {
		res := admin.ExecParams(ctx, "SELECT pg_current_wal_lsn()::text", nil, nil, nil, nil).Read()
		if res.Err != nil || len(res.Rows) != 1 {
			t.Fatalf("reading the server's log position: %v", res.Err)
		}
		return string(res.Rows[0][0])
	}
	var lastHeard time.Time
	var lastWAL string
	unprompted := false
	for end := time.Now().Add(45 * time.Second); !unprompted && time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		heard, _ := conn.Liveness()
		if heard.Equal(lastHeard) {
			continue
		}
		wal := walNow()
		unprompted = !lastHeard.IsZero() && wal == lastWAL
		lastHeard, lastWAL = heard, wal
	}
	if !unprompted {
		t.Fatal("for 45s the server spoke only when its log moved; a caught-up stream on a quiet " +
			"database would hear nothing between those moves and read as dead")
	}
	if _, data := conn.Liveness(); !data.IsZero() {
		t.Errorf("lastData = %v on a stream that carried no transaction", data)
	}
}

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
	"github.com/elastio/database-monitoring-agent/internal/replication"
	"github.com/elastio/database-monitoring-agent/internal/source"
)

// A REAL TERMINATED WALSENDER, RECONNECTED.
//
// The unit tests prove the supervisor is wired in by failing a scripted source.
// This one proves it against the event that motivated #104: PostgreSQL closing
// the connection out from under a running consumer. Before the wiring, that
// ended the process and monitoring stopped until a human noticed, while the
// abandoned slot kept growing on the customer's primary.
//
// THIS TEST COULD NOT BE WRITTEN UNTIL #150 WAS FIXED. It has to hold a
// replication slot open across a deliberate termination, which is precisely the
// window a sibling package's server-wide setting change was killing. Two tests
// were already made faster to dodge it; this one cannot dodge it, because
// holding the slot IS the test. It takes the shared lock like the others.
func TestLiveATerminatedWalsenderIsReconnected(t *testing.T) {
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

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	table := "quell_sup_" + suffix
	pub := "quell_sup_pub_" + suffix
	slot := "quell_sup_slot_" + suffix

	exec := func(sql string) {
		t.Helper()
		if err := admin.Exec(ctx, sql).Close(); err != nil {
			t.Fatalf("%s: %v", strings.SplitN(sql, " ", 3)[0], err)
		}
	}

	exec(fmt.Sprintf("CREATE TABLE %s (id int primary key, note text)", table))
	exec(fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", pub, table))
	exec(fmt.Sprintf("INSERT INTO %s SELECT g, 'r' || g FROM generate_series(1, 3000) g", table))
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

	const before, after = 5, 3
	del := func(from, count int) {
		t.Helper()
		for i := 0; i < count; i++ {
			lo := from + i*100
			exec(fmt.Sprintf("DELETE FROM %s WHERE id > %d AND id <= %d", table, lo, lo+100))
		}
	}
	del(0, before)

	var attempts int
	connect := func(c context.Context) (source.Source, error) {
		attempts++
		conn, err := replication.Connect(c, replication.Options{
			ConnString: dsn, Slot: slot, Publication: pub,
		})
		if err != nil {
			return nil, err
		}
		return pgoutput.NewSource("live", slot, conn), nil
	}

	led, err := ledger.OpenFile(filepath.Join(t.TempDir(), "l.ndjson"))
	if err != nil {
		t.Fatalf("ledger: %v", err)
	}
	defer led.Close()

	// Kill the walsender once it exists, then commit the rest. The idle window
	// is generous because this test is measuring recovery, not latency.
	killed := make(chan struct{})
	go func() {
		defer close(killed)
		for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
			res := admin.ExecParams(ctx, fmt.Sprintf(
				"SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots "+
					"WHERE slot_name = '%s' AND active_pid IS NOT NULL", slot),
				nil, nil, nil, nil).Read()
			if res.Err == nil && len(res.Rows) == 1 {
				time.Sleep(300 * time.Millisecond)
				del(500, after)
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Error("no walsender ever appeared to terminate; this test did not exercise a reconnect")
	}()

	got, err := stream(ctx, connect, led, 4*time.Second, "live", slot, 5)
	<-killed

	if err != nil {
		t.Fatalf("a terminated walsender was fatal: %v\n\nThis is the event #104 is about: "+
			"a restart, a failover or a pg_terminate_backend ending detection until somebody "+
			"notices, while the abandoned slot keeps its write-ahead log on the primary.", err)
	}
	if attempts < 2 {
		t.Fatalf("connected %d time(s); the walsender was terminated and nothing reconnected", attempts)
	}
	if len(got) != before+after {
		t.Errorf("the window holds %d transactions, want %d — the reconnect did not finish "+
			"what the first attempt started", len(got), before+after)
	}

	seen := map[string]bool{}
	for _, e := range got {
		if seen[e.LogicalID()] {
			t.Errorf("%s appears twice in one window; a redelivery was stored rather than "+
				"recognised", e.LogicalID())
		}
		seen[e.LogicalID()] = true
	}

	t.Logf("reconnect measured: %d connections, %d transactions before the kill and %d after, "+
		"window holds %d", attempts, before, after, len(got))
}

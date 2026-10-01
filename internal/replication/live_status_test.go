package replication_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
	"github.com/elastio/database-monitoring-agent/internal/replication"
)

// A consumer busy for longer than wal_sender_timeout keeps its stream.
//
// Found on blue-stack dev (#9): an agent catching up a 1.1 GB backlog was
// disconnected every two minutes with "terminating walsender process due to
// replication timeout" and made almost no progress. While a backlog drains,
// the position the agent may confirm does not move, so nothing called Confirm,
// and the walsender's reply-request keepalive waited in the socket behind the
// data until the consumer reached it -- after the server had given up.
//
// The test stalls the consumer outright: three timeouts with nobody calling
// Next. The connection has to say it is alive on its own. The timeout is set
// on this connection only, through the startup options, so the test does not
// change the server for anyone else.
func TestLiveAStalledConsumerKeepsItsStream(t *testing.T) {
	dsn := os.Getenv("QUELL_PG_DSN")
	if dsn == "" {
		t.Skip("QUELL_PG_DSN is not set; this test needs a PostgreSQL with wal_level=logical")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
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
	table, pub, slot := "quell_stall_"+suffix, "quell_pub_"+suffix, "quell_slot_"+suffix
	exec := func(sql string) {
		t.Helper()
		if err := admin.Exec(ctx, sql).Close(); err != nil {
			t.Fatalf("%s: %v", strings.SplitN(sql, " ", 3)[0], err)
		}
	}
	exec(fmt.Sprintf("CREATE TABLE %s (id int primary key)", table))
	exec(fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", pub, table))
	exec(fmt.Sprintf("SELECT pg_create_logical_replication_slot('%s', 'pgoutput')", slot))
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
		if err := admin.Exec(c, fmt.Sprintf("DROP PUBLICATION IF EXISTS %s", pub)).Close(); err != nil {
			t.Errorf("could not drop publication %s: %v", pub, err)
		}
		if err := admin.Exec(c, fmt.Sprintf("DROP TABLE IF EXISTS %s", table)).Close(); err != nil {
			t.Errorf("could not drop table %s: %v", table, err)
		}
	})

	const timeout = 2 * time.Second
	cfg, err := pgconn.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = map[string]string{}
	}
	cfg.RuntimeParams["options"] = fmt.Sprintf("-c wal_sender_timeout=%dms", timeout.Milliseconds())

	conn, err := replication.Connect(ctx, replication.Options{Config: cfg, Slot: slot, Publication: pub})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()

	// The positive control: a walsender started with these options really does
	// run with the short timeout. Without it, a server that ignored the option
	// would let the test pass on its 60 s default.
	if got := walsenderTimeout(t, ctx, cfg); got != "2s" {
		t.Fatalf("a walsender started with these options reports wal_sender_timeout %q, "+
			"want 2s: the stall below would prove nothing", got)
	}

	// A transaction waiting in the stream, then a stall three timeouts long with
	// nobody reading it: the shape of a consumer busy with a backlog.
	exec(fmt.Sprintf("INSERT INTO %s VALUES (1)", table))
	time.Sleep(3 * timeout)

	// Then a transaction written AFTER the stall. Reading the first one proves
	// nothing: it was already in this end's socket buffer, so it reads back
	// even from a walsender the server has terminated, and the server tells
	// only its own log that it did ("terminating walsender process due to
	// replication timeout" is never sent to the client). The first version of
	// this test read only that transaction and passed against the broken code
	// while the server log showed the walsender gone two seconds in. Only a
	// transaction that has to come from a live walsender proves there is one.
	exec(fmt.Sprintf("INSERT INTO %s VALUES (2)", table))

	read, cancelRead := context.WithTimeout(ctx, 10*time.Second)
	defer cancelRead()
	for commits := 0; commits < 2; {
		msg, err := conn.Next(read)
		if err != nil {
			t.Fatalf("after %d of 2 transactions, the stream did not survive a consumer "+
				"stalled for %v against a wal_sender_timeout of %v: %v",
				commits, 3*timeout, timeout, err)
		}
		decoded, err := pgoutput.Decode(msg)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if _, ok := decoded.(pgoutput.Commit); ok {
			commits++
		}
	}
}

// walsenderTimeout opens a second replication connection with the same
// startup options and asks it for wal_sender_timeout. pg_settings in an
// ordinary session shows that session's value, not a walsender's.
func walsenderTimeout(t *testing.T, ctx context.Context, cfg *pgconn.Config) string {
	t.Helper()
	cfg = cfg.Copy()
	cfg.RuntimeParams["replication"] = "database"
	c, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("replication connect for the control: %v", err)
	}
	defer c.Close(ctx)
	res, err := c.Exec(ctx, "SHOW wal_sender_timeout").ReadAll()
	if err != nil {
		t.Fatalf("SHOW wal_sender_timeout on a walsender: %v", err)
	}
	if len(res) != 1 || len(res[0].Rows) != 1 {
		t.Fatalf("SHOW wal_sender_timeout returned %d results", len(res))
	}
	return string(res[0].Rows[0][0])
}

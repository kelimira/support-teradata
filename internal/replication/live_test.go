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

// Conn must satisfy the seam it exists to fill. A compile-time assertion, so a
// signature drift is a build failure rather than a runtime surprise.
var _ pgoutput.Transport = (*replication.Conn)(nil)

// The unit tests in this package script the server. This one does not: it drives
// a real PostgreSQL, over a real replication connection, and decodes what comes
// back with the same decoder the product uses.
//
// It exists because everything above it -- decoder, envelope, ledger,
// acknowledgement -- was built and verified against RECORDED bytes. Recorded
// bytes prove the decoder reads what a server once sent. They cannot prove this
// package can still open the connection that produces them.
//
// It is no longer the only test that needs a database. Its siblings are
// TestLiveTheSlotResumesPastTheAcknowledgedTransaction, which asks what the
// server does with a position we confirmed, and internal/retention's, which
// asks whether the slot query returns what that package believes. CI counts
// every TestLive* it can find and fails if any SKIPPED, so a new one is
// covered by adding it.
//
// QUELL_PG_DSN must point at a server with wal_level=logical. CI supplies one;
// see the guard there that fails if this test skipped rather than ran.
func TestLiveReplicationRoundTrip(t *testing.T) {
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
	// NOT `defer admin.Close(ctx)`. Deferred calls run when the test function
	// returns; t.Cleanup runs after that. Deferring the close meant every cleanup
	// statement below ran against a closed connection, failed with "conn closed",
	// and had its error discarded -- leaking a WAL-pinning replication slot on
	// every run. Cleanups run last-in-first-out, so registering this one FIRST
	// makes it run LAST, after the drops that need it.
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		admin.Close(c)
	})

	// A unique suffix so a failed run does not poison the next one, and so two
	// runs against the same server do not collide.
	//
	// This was `UnixNano() % 1_000_000`, which looks unique and is not: the
	// clock's resolution here is a microsecond, so the last three digits are
	// always zero and the suffix has about a thousand distinct values. Twenty
	// runs collide roughly a fifth of the time, and `-count=N` -- the way one
	// hunts exactly the kind of race this test just had -- fails on a duplicate
	// table instead. The counter makes it unique within a process and the clock
	// keeps it unique across them.
	// This test opens a replication connection, so it must not overlap the one
	// that changes the server for everybody. See live_lock_test.go.
	holdSlotShared(t, ctx, admin)

	suffix := fmt.Sprintf("%d_%d", time.Now().UnixNano(), atomic.AddUint64(&liveSuffix, 1))
	table := "quell_live_" + suffix
	pub := "quell_pub_" + suffix
	slot := "quell_slot_" + suffix

	exec := func(sql string) {
		t.Helper()
		if err := admin.Exec(ctx, sql).Close(); err != nil {
			t.Fatalf("%s: %v", strings.SplitN(sql, " ", 3)[0], err)
		}
	}

	exec(fmt.Sprintf("CREATE TABLE %s (id int primary key, note text)", table))
	exec(fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", pub, table))
	exec(fmt.Sprintf("SELECT pg_create_logical_replication_slot('%s', 'pgoutput')", slot))

	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		// The slot holds WAL on the server until it is dropped, so a leaked one is
		// unbounded retention -- the exact fault this product exists to prevent.
		// The drop is retried because the walsender does not detach the instant
		// the client disconnects, and a slot that is still active refuses to drop.
		var err error
		for attempt := 0; attempt < 20; attempt++ {
			if err = admin.Exec(c, fmt.Sprintf("SELECT pg_drop_replication_slot('%s')", slot)).Close(); err == nil {
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
		// A cleanup that cannot clean up must SAY so. Discarding this error is
		// what let five slots accumulate unnoticed; the failure is not the race,
		// it is that nothing asserted on the outcome.
		if err != nil {
			t.Errorf("could not drop replication slot %s, which now pins WAL "+
				"indefinitely: %v", slot, err)
		}
		if err := admin.Exec(c, fmt.Sprintf("DROP PUBLICATION IF EXISTS %s", pub)).Close(); err != nil {
			t.Errorf("could not drop publication %s: %v", pub, err)
		}
		if err := admin.Exec(c, fmt.Sprintf("DROP TABLE IF EXISTS %s", table)).Close(); err != nil {
			t.Errorf("could not drop table %s: %v", table, err)
		}
	})

	// Produce traffic AFTER the slot exists, so the slot captures it.
	exec(fmt.Sprintf("INSERT INTO %s VALUES (1, 'first'), (2, 'second')", table))
	exec(fmt.Sprintf("UPDATE %s SET note = 'changed' WHERE id = 1", table))
	exec(fmt.Sprintf("DELETE FROM %s WHERE id = 2", table))

	conn, err := replication.Connect(ctx, replication.Options{
		ConnString:  dsn,
		Slot:        slot,
		Publication: pub,
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()

	// Read until the stream has delivered the three transactions, or time runs
	// out. Each message goes through the product's decoder: a byte layout this
	// package gets wrong shows up here as a decode error, which is the point.
	read, cancelRead := context.WithTimeout(ctx, 30*time.Second)
	defer cancelRead()

	kinds := map[string]int{}
	var lastCommit uint64
	for commits := 0; commits < 3; {
		msg, err := conn.Next(read)
		if err != nil {
			t.Fatalf("Next after %v: %v", kinds, err)
		}
		decoded, err := pgoutput.Decode(msg)
		if err != nil {
			t.Fatalf("the product decoder rejected a live message %q: %v", rune(msg[0]), err)
		}
		kinds[fmt.Sprintf("%T", decoded)]++
		if c, ok := decoded.(pgoutput.Commit); ok {
			commits++
			lastCommit = c.CommitLSN
		}
	}

	for _, want := range []string{"pgoutput.Begin", "pgoutput.Relation", "pgoutput.Insert",
		"pgoutput.Update", "pgoutput.Delete", "pgoutput.Commit"} {
		if kinds[want] == 0 {
			t.Errorf("no %s in the live stream; saw %v", want, kinds)
		}
	}

	if lastCommit == 0 {
		t.Fatal("the last commit reported position 0")
	}

	// Liveness, against a real server. The unit tests pin the quiet-versus-dead
	// distinction with a scripted stream; this only confirms the marks move at
	// all when a genuine PostgreSQL is on the other end. Waiting for a real
	// keepalive would mean waiting out wal_sender_timeout/2, which is far too
	// long for a suite that runs on every push.
	heard, data := conn.Liveness()
	if data.IsZero() {
		t.Error("lastData is zero after streaming three transactions from a live server")
	}
	if heard.Before(data) {
		t.Errorf("lastHeard %v is before lastData %v; hearing data is hearing from the "+
			"server, so heard can never lag it", heard, data)
	}

	// Acknowledging is the irreversible half. It must succeed, and it must not
	// be the thing that reveals a wrong message layout.
	if err := conn.Confirm(ctx, lastCommit); err != nil {
		t.Fatalf("Confirm: %v", err)
	}

	// The server acted on it. Read the position back and compare it to the exact
	// position we sent.
	//
	// The first version of this asserted only that the value was not "0/0", and
	// that proved NOTHING: PostgreSQL sets a non-zero confirmed_flush_lsn at slot
	// CREATION, before any client connects. An adversarial review demonstrated the
	// hole by replacing Confirm's body with `return nil` -- sending the server
	// nothing at all -- and this test still passed, reporting a position the
	// client had never produced. In the one test CI has a special guard to ensure
	// actually runs, in the package that decides when PostgreSQL may destroy WAL.
	// POLLED, and the polling is not a weakening. Confirm writes a standby
	// status update to the socket with replyRequested false and returns; it
	// waits for nothing, and the walsender applies it asynchronously. So the
	// value read here on a SEPARATE connection races the server, and reading it
	// once is a coin flip -- CI lost that flip on a change to an unrelated
	// package, which is how a test in charge of when PostgreSQL may destroy WAL
	// gets re-run until green and then believed.
	//
	// The assertion it makes is unchanged: the slot must reach EXACTLY the
	// position passed to Confirm. A Confirm that sends nothing never reaches it
	// and still fails here, which is the hole the adversarial review found.
	// Waiting only removes the dependence on scheduling.
	want := fmt.Sprintf("%X/%X", uint32(lastCommit>>32), uint32(lastCommit))
	var confirmed string
	deadline := time.Now().Add(5 * time.Second)
	for {
		res := admin.ExecParams(ctx,
			fmt.Sprintf("SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = '%s'", slot),
			nil, nil, nil, nil).Read()
		if res.Err != nil {
			t.Fatalf("reading the slot back: %v", res.Err)
		}
		if len(res.Rows) == 1 && len(res.Rows[0]) == 1 {
			confirmed = string(res.Rows[0][0])
		}
		if confirmed == want || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if confirmed != want {
		t.Errorf("the slot's confirmed position is %q after 5s; want %q, the exact position "+
			"passed to Confirm. A mismatch means the standby status update did not reach the "+
			"server, or reached it and was not understood.", confirmed, want)
	}
	t.Logf("live stream verified: %v, slot confirmed at %s", kinds, confirmed)
}

// liveSuffix keeps fixture names distinct between tests in one process.
var liveSuffix uint64

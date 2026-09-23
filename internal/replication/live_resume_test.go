package replication_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
	"github.com/elastio/database-monitoring-agent/internal/replication"
	"github.com/elastio/database-monitoring-agent/internal/source"
)

// Does the slot actually advance past the last transaction we acknowledged?
//
// This is the live half of #105, and it is the shape of test that would have
// caught it. Everything above the transport was verified against RECORDED
// bytes, and recorded bytes cannot answer this question at all: what a
// confirmed position MEANS is decided by the server, on the next connection.
//
// The defect: pgoutput's Commit carries a commit position (identity) and an end
// position (where the stream may resume), and the connector confirmed the
// first. The server then resumed decoding AT the commit record, so every
// reconnect redelivered the last confirmed transaction. Idempotency hid it --
// the ledger recognised the duplicate and the run looked clean, which is
// precisely why a restart LOOKED like a successful resume in #102.
//
// So this test asserts on the one thing idempotency cannot hide: WHICH
// transaction arrives first on the next connection.
//
// Asking it that way rather than "does the old one come back" is deliberate. An
// absence can only be observed by waiting, and the first version of this test
// waited ten seconds with a slot open -- during which a sibling package's live
// test sets max_slot_wal_keep_size server-wide and churns enough WAL to
// invalidate every slot on the server, terminating this one's walsender:
//
//	streaming: receive message failed: FATAL: terminating connection due to
//	administrator command (SQLSTATE 57P01)
//
// It passed alone and failed under `go test ./...`, which runs packages
// concurrently. Waiting for a presence instead returns as soon as the stream
// delivers -- measured at 0.06s, because a redelivery arrives the instant the
// server starts decoding -- so the window in which anything can interfere is
// gone rather than merely narrowed. The interference itself is real and is
// filed separately; this test simply has no reason to be exposed to it.
func TestLiveTheSlotResumesPastTheAcknowledgedTransaction(t *testing.T) {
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
		c, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		admin.Close(c)
	})

	holdSlotShared(t, ctx, admin)

	suffix := fmt.Sprintf("%d_%d", time.Now().UnixNano(), atomic.AddUint64(&liveSuffix, 1))
	table := "quell_resume_" + suffix
	pub := "quell_resume_pub_" + suffix
	slot := "quell_resume_slot_" + suffix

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

	// Three separate transactions, so "the last one" is unambiguous.
	exec(fmt.Sprintf("INSERT INTO %s VALUES (1, 'one')", table))
	exec(fmt.Sprintf("INSERT INTO %s VALUES (2, 'two')", table))
	exec(fmt.Sprintf("INSERT INTO %s VALUES (3, 'three')", table))

	// --- first connection: consume all three and acknowledge the last --------
	first := streamSome(t, ctx, dsn, slot, pub, 3)
	if len(first) != 3 {
		t.Fatalf("first connection saw %d transactions, want 3", len(first))
	}

	acknowledged := first[len(first)-1].Commit

	// One more transaction, written AFTER the acknowledgement. It is the thing
	// a correctly resumed stream must deliver first.
	exec(fmt.Sprintf("INSERT INTO %s VALUES (4, 'four')", table))

	// --- second connection: the same slot ------------------------------------
	second := streamSome(t, ctx, dsn, slot, pub, 1)
	if len(second) == 0 {
		t.Fatal("the second connection received nothing at all; a transaction written after " +
			"the acknowledgement must still be delivered")
	}

	if got := second[0].Commit; got.Ordinal <= acknowledged.Ordinal {
		t.Errorf("the first transaction on the new connection was %s, at or before the "+
			"acknowledged position %s — the slot resumed AT the last transaction and "+
			"redelivered it instead of moving past it (#105)", got.Raw, acknowledged.Raw)
	}
}

// streamSome opens a replication connection, consumes up to want transactions
// through the product's own source, acknowledges the last one it saw, and
// closes. It returns what it received, which may be fewer than want.
func streamSome(t *testing.T, ctx context.Context, dsn, slot, pub string, want int) []evidence.Envelope {
	t.Helper()

	conn, err := replication.Connect(ctx, replication.Options{
		ConnString:  dsn,
		Slot:        slot,
		Publication: pub,
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()

	// Every call here waits for a transaction that EXISTS, so this deadline is
	// a failure timeout rather than a polling interval: reaching it means the
	// server did not deliver something it should have.
	read, done := context.WithTimeout(ctx, 20*time.Second)
	defer done()

	src := pgoutput.NewSource("live", slot, conn)
	out, errs := src.Envelopes(read)

	var got []evidence.Envelope
	for env := range out {
		got = append(got, env)
		if len(got) >= want {
			done() // stop the stream; the range below drains what is in flight
		}
	}
	for err := range errs {
		// A deadline is how this function ends on purpose, and end-of-stream is
		// how it ends when the server closes first. Neither is a failure.
		if err != nil &&
			!errors.Is(err, context.DeadlineExceeded) &&
			!errors.Is(err, context.Canceled) &&
			!errors.Is(err, source.ErrEndOfStream) {
			t.Fatalf("streaming: %v", err)
		}
	}

	// Acknowledge the last transaction actually received. Nothing is
	// acknowledged if nothing arrived -- there would be nothing to confirm, and
	// confirming a position this source never emitted is refused anyway.
	if len(got) > 0 {
		last := got[len(got)-1].Commit
		ack, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		if err := src.Acknowledge(ack, last); err != nil {
			t.Fatalf("acknowledging %s: %v", last.Raw, err)
		}
	}
	return got
}

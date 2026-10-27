package agent_test

import (
	"context"
	"encoding/hex"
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
	"github.com/elastio/database-monitoring-agent/internal/scanfixture"
	"github.com/elastio/database-monitoring-agent/internal/window"
)

// THE WHOLE PATH, WITH EVERYTHING REAL: a walsender, pgoutput decoding with
// the values sampled as each change is decoded and before it is minimised,
// and Elastio's encryption detector answering over gRPC. Paired: one table's
// column is overwritten with high-entropy bytes, another is rewritten with
// prose in the same window, and only the first may come back encrypted.
//
//	bash scripts/ed-server.sh start "$DIR"
//	QUELL_PG_DSN=... QUELL_ED_ADDR=127.0.0.1:50051 QUELL_ED_DIR="$DIR" go test ./internal/agent -run LiveEncryption
func TestLiveEncryptionInPlaceIsRaisedByTheDetector(t *testing.T) {
	dsn, edAddr, edDir := os.Getenv("QUELL_PG_DSN"), os.Getenv("QUELL_ED_ADDR"), os.Getenv("QUELL_ED_DIR")
	if dsn == "" || edAddr == "" || edDir == "" {
		t.Skip("QUELL_PG_DSN, QUELL_ED_ADDR and QUELL_ED_DIR must all be set; this test needs PostgreSQL and scripts/ed-server.sh")
	}
	if u, err := url.Parse(dsn); err == nil && u.Query().Get("sslmode") == "" {
		// Append rather than re-encode: libpq reads "+" in a query value
		// literally, which a round trip through url.Values would not keep.
		u.RawQuery = strings.TrimPrefix(u.RawQuery+"&sslmode=disable", "&")
		dsn = u.String()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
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
	vault, notes := "quell_vault_"+suffix, "quell_notes_"+suffix
	docs := "quell_docs_" + suffix
	pub, slot := "quell_ca_pub_"+suffix, "quell_ca_slot_"+suffix
	exec := func(sql string) {
		t.Helper()
		if err := admin.Exec(ctx, sql).Close(); err != nil {
			t.Fatalf("%s: %v", strings.SplitN(sql, " ", 3)[0], err)
		}
	}
	exec(fmt.Sprintf("CREATE TABLE %s (id int primary key, payload bytea)", vault))
	exec(fmt.Sprintf("CREATE TABLE %s (id int primary key, body text)", notes))
	exec(fmt.Sprintf("CREATE TABLE %s (id int primary key, payload bytea)", docs))
	exec(fmt.Sprintf("INSERT INTO %s VALUES (1, decode('%s', 'hex')), (2, decode('%s', 'hex'))", docs, hex.EncodeToString(scanfixture.Gzip()), hex.EncodeToString(scanfixture.Gzip())))
	exec(fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s, %s, %s", pub, vault, notes, docs))
	exec(fmt.Sprintf("INSERT INTO %s SELECT g, convert_to('invoice ' || g || ' for Acme, net thirty', 'UTF8') FROM generate_series(1, 1000) g", vault))
	exec(fmt.Sprintf("INSERT INTO %s SELECT g, 'note ' || g FROM generate_series(1, 1000) g", notes))
	exec(fmt.Sprintf("ANALYZE %s", vault))
	exec(fmt.Sprintf("ANALYZE %s", notes))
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
		_ = admin.Exec(c, fmt.Sprintf("DROP TABLE IF EXISTS %s, %s, %s", vault, notes, docs)).Close()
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
	scratch, err := os.MkdirTemp(edDir, "agent-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(scratch) })
	go func() {
		done <- agent.Run(runCtx, agent.Config{
			ServerURL: server.URL, APIKey: server.token, DatabaseURL: dsn,
			Slot: slot, Publication: pub, LedgerPath: filepath.Join(t.TempDir(), "ledger"),
			AgentVersion: "live-test", Policy: policy,
			Intervals:       agent.Intervals{Tick: 100 * time.Millisecond, Observe: 200 * time.Millisecond, Keepalive: time.Minute, Heartbeat: 200 * time.Millisecond},
			Log:             logger,
			ContentAnalysis: &agent.ContentAnalysis{Addr: edAddr, ScratchDir: scratch},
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

	// One transaction: every row of the vault overwritten with 64
	// high-entropy bytes, every row of the notes rewritten with prose.
	exec(fmt.Sprintf(`BEGIN;
UPDATE %s SET payload = sha256(convert_to('k' || id, 'UTF8')) || sha256(convert_to('j' || id, 'UTF8'));
UPDATE %s SET body = 'revised note ' || id || ' for the quarterly review, see attached';
UPDATE %s SET payload = decode('%s', 'hex') WHERE id = 1;
INSERT INTO %s VALUES (3, decode('%s', 'hex'));
INSERT INTO %s VALUES (4, decode('%s', 'hex'));
COMMIT`, vault, notes, docs, hex.EncodeToString(scanfixture.CorruptedGzip()), docs, hex.EncodeToString(scanfixture.Gzip()), docs, hex.EncodeToString(scanfixture.CorruptedGzip())))

	windows := waitFor(t, "a judged window", func() []protocol.JudgedWindow { return server.snapshot().windows }, func(w []protocol.JudgedWindow) bool { return len(w) >= 1 })
	var f *rules.Finding
	for i := range windows[0].Findings {
		if windows[0].Findings[i].Detector == rules.DetectorBulkOverwrite {
			f = &windows[0].Findings[i]
		}
	}
	if f == nil {
		t.Fatalf("no overwrite finding: %+v", windows[0].Findings)
	}
	want := "public." + vault
	if len(f.Encrypted) != 1 || f.Encrypted[0].Relation != want || f.Encrypted[0].Column != "payload" {
		t.Fatalf("encrypted columns %+v, want exactly %s.payload -- the prose table must not be called encrypted", f.Encrypted, want)
	}
	// One transaction wrote every value, so it is both ends of the column's span.
	if e := f.Encrypted[0]; e.FirstCommit == nil || e.LastCommit == nil || e.FirstCommit.TransactionRef == "" ||
		*e.FirstCommit != *e.LastCommit || e.FirstCommit.CommitPosition != windows[0].To.Raw {
		t.Errorf("encrypted column commits %+v .. %+v, want the one rewriting transaction at %s", e.FirstCommit, e.LastCommit, windows[0].To.Raw)
	}
	if f.Verdict != rules.VerdictFinding || f.Severity != rules.SeverityHigh {
		t.Errorf("verdict %s/%s, want a high finding", f.Verdict, f.Severity)
	}
	if !strings.HasPrefix(f.Explanation, "encrypted values were found among those now held by "+want+".payload") &&
		!strings.HasPrefix(f.Explanation, "the values now held by "+want+".payload are encrypted") {
		t.Errorf("explanation: %s", f.Explanation)
	}
	var corrupted *rules.Finding
	for i := range windows[0].Findings {
		if windows[0].Findings[i].Detector == rules.DetectorCorruption {
			corrupted = &windows[0].Findings[i]
		}
	}
	if corrupted == nil || len(corrupted.Corrupted) != 1 || corrupted.Corrupted[0].Relation != "public."+docs || corrupted.Corrupted[0].Values != 2 {
		t.Fatalf("corruption must include damaged insert and update, excluding intact inserts: %+v", corrupted)
	}
	if corrupted.RowsCorrupted == nil || *corrupted.RowsCorrupted != 2 || corrupted.Observed == nil || corrupted.Observed.FirstDestructive == nil || corrupted.Observed.LastDestructive == nil {
		t.Fatalf("corruption must retain distinct rows and confirmed commit times: %+v", corrupted)
	}
	left, _ := os.ReadDir(scratch)
	if len(left) != 0 {
		t.Errorf("%d sample file(s) left for the detector", len(left))
	}
}

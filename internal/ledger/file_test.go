package ledger_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/ledger/ledgertest"
)

// The same suite the memory ledger passes. The package comment promised that a
// persistent implementation would be "judged against exactly the properties the
// first established", and this is where that is collected on.
func TestFileConformance(t *testing.T) {
	ledgertest.RunConformance(t, func() ledger.Ledger {
		dir := t.TempDir()
		l, err := ledger.OpenFile(filepath.Join(dir, "quell.ndjson"))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		t.Cleanup(func() { l.Close() })
		return l
	})
}

func envelope(t *testing.T, source string, ordinal uint64, rows int) evidence.Envelope {
	t.Helper()
	ts, err := evidence.NewTimestampFromLayout("2026-08-21T00:00:00.000000Z")
	if err != nil {
		t.Fatalf("timestamp: %v", err)
	}
	e := evidence.Envelope{
		SchemaVersion: "1", SourceID: source, SourceType: evidence.SourcePostgreSQL,
		Lineage: "1", TransactionRef: "900",
		Begin:      evidence.Position{Raw: "0/1000", Ordinal: ordinal - 1},
		Commit:     evidence.Position{Raw: "0/2000", Ordinal: ordinal},
		CommitTime: ts,
	}
	for i := 0; i < rows; i++ {
		v := "row"
		e.Changes = append(e.Changes, evidence.Change{
			Seq: i, Operation: evidence.OpDelete, Schema: "public", Table: "orders",
			Key: map[string]*string{"id": &v},
		})
	}
	return e
}

// TestEvidenceSurvivesTheProcess is the defect, reduced.
//
// Ten transactions accepted, the ledger closed, and a NEW ledger opened over the
// same file. With the in-memory implementation this loses everything; the
// measured version of it lost nine of ten and 450 deleted rows, and reported a
// healthy run over the survivor.
func TestEvidenceSurvivesTheProcess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quell.ndjson")
	ctx := context.Background()

	first, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for i := 1; i <= 10; i++ {
		if _, err := first.Accept(ctx, envelope(t, "rs", uint64(i*100), 50)); err != nil {
			t.Fatalf("accept %d: %v", i, err)
		}
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// A different process, as far as the ledger is concerned.
	second, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer second.Close()

	if n := second.Len(); n != 10 {
		t.Fatalf("%d transactions survived the restart, want 10", n)
	}
	pos, ok, err := second.Accepted(ctx, "rs", "1")
	if err != nil {
		t.Fatalf("accepted: %v", err)
	}
	if !ok || pos.Ordinal != 1000 {
		t.Fatalf("accepted position after restart is %v (ok=%v), want ordinal 1000", pos, ok)
	}

	// And the evidence itself, not merely a count.
	envs, err := second.Since(ctx, "rs", "1", evidence.Position{}, 0)
	if err != nil {
		t.Fatalf("since: %v", err)
	}
	rows := 0
	for _, e := range envs {
		rows += len(e.Changes)
	}
	if rows != 500 {
		t.Fatalf("%d row changes survived, want 500", rows)
	}
}

// TestARestartDoesNotReAcceptWhatItAlreadyHas. Redelivery after a restart is
// the ordinary case -- the source resumes from the acknowledged position and
// the boundary is inclusive -- so a reopened ledger must recognise its own
// records rather than storing them twice.
func TestARestartDoesNotReAcceptWhatItAlreadyHas(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quell.ndjson")
	ctx := context.Background()
	env := envelope(t, "rs", 100, 3)

	first, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	fresh, err := first.Accept(ctx, env)
	if err != nil || !fresh {
		t.Fatalf("first accept: fresh=%v err=%v", fresh, err)
	}
	first.Close()

	second, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer second.Close()

	fresh, err = second.Accept(ctx, env)
	if err != nil {
		t.Fatalf("re-accept: %v", err)
	}
	if fresh {
		t.Error("a reopened ledger did not recognise its own record and accepted it a second time")
	}
	if n := second.Len(); n != 1 {
		t.Errorf("ledger holds %d records after a redelivery, want 1", n)
	}
}

// TestAPartialRecordIsDiscardedNotRead. A crash mid-write leaves a half-written
// line. It was never acknowledged, so it must not come back as evidence -- and
// the ledger must still be usable afterwards.
func TestAPartialRecordIsDiscardedNotRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quell.ndjson")
	ctx := context.Background()

	l, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := l.Accept(ctx, envelope(t, "rs", 100, 2)); err != nil {
		t.Fatalf("accept: %v", err)
	}
	l.Close()

	// The crash: a second record, cut off mid-line.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open for the partial write: %v", err)
	}
	if _, err := f.WriteString(`{"schema_version":"1","source_id":"rs","commit":{"raw":"0/30`); err != nil {
		t.Fatalf("partial write: %v", err)
	}
	f.Close()

	reopened, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("a torn write made the ledger unopenable: %v", err)
	}
	defer reopened.Close()

	if n := reopened.Len(); n != 1 {
		t.Fatalf("ledger holds %d records, want 1: the torn write was read as evidence", n)
	}

	// THE FILE, not just the count. Checking Len() alone let a recovery that
	// never truncated pass: the ledger would ignore the torn tail in memory
	// while leaving it on disk, so every external reader -- and the "readable
	// with cat" promise is the whole reason this format was chosen -- would
	// choke on it until some later write happened to cover it.
	onDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if _, err := evidence.ReadNDJSON(bytes.NewReader(onDisk)); err != nil {
		t.Errorf("the file still holds the torn record, so anything reading it as "+
			"NDJSON fails: %v", err)
	}

	// Still writable, and the next record lands where the partial one was.
	if _, err := reopened.Accept(ctx, envelope(t, "rs", 200, 2)); err != nil {
		t.Fatalf("accept after recovery: %v", err)
	}
	if n := reopened.Len(); n != 2 {
		t.Fatalf("ledger holds %d records after a further accept, want 2", n)
	}

	// And the file is once more a clean sequence of records.
	//
	// Closed first, deliberately: a ledger holds an exclusive lock, so a second
	// handle on one path is refused. That refusal is the point -- two handles
	// overwrite each other's records and leave a file that never opens again.
	if err := reopened.Close(); err != nil {
		t.Fatalf("close before reopening: %v", err)
	}
	again, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("second reopen: %v", err)
	}
	defer again.Close()
	if n := again.Len(); n != 2 {
		t.Fatalf("after recovery and reopen the ledger holds %d, want 2", n)
	}
}

// TestACorruptRecordRefusesToOpen. A COMPLETE line that does not parse is not
// the same as a torn one: it means the file was corrupted rather than
// interrupted. Skipping it would be silent evidence loss, which is the defect
// this component exists to prevent.
func TestACorruptRecordRefusesToOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quell.ndjson")
	ctx := context.Background()

	l, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := l.Accept(ctx, envelope(t, "rs", 100, 2)); err != nil {
		t.Fatalf("accept: %v", err)
	}
	l.Close()

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open to corrupt: %v", err)
	}
	f.WriteString("this is not evidence\n")
	f.Close()

	if _, err := ledger.OpenFile(path); err == nil {
		t.Fatal("a complete but unparseable record was skipped; a ledger that drops what it cannot read is lossy")
	} else if !strings.Contains(err.Error(), "corrupt rather than truncated") {
		t.Fatalf("unhelpful error: %v", err)
	}
}

// TestTheLedgerIsReadableWithoutQuell. The file is the evidence. If it needs
// this program to be read, it is a database rather than a record.
func TestTheLedgerIsReadableWithoutQuell(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quell.ndjson")
	ctx := context.Background()

	l, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := l.Accept(ctx, envelope(t, "rs", uint64(i*100), 2)); err != nil {
			t.Fatalf("accept: %v", err)
		}
	}
	l.Close()

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	lines := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("%d lines for 3 transactions", len(lines))
	}
	for i, line := range lines {
		if _, err := evidence.Unmarshal([]byte(line)); err != nil {
			t.Errorf("line %d is not evidence anybody could read: %v", i+1, err)
		}
	}
}

// TestEveryAcceptSyncsBeforeReturning guards the ordering the component exists
// for: the caller acknowledges a replication position on the strength of
// Accept's return value, so the fsync cannot be deferred for throughput.
//
// It checks that Sync was CALLED, not that the disk obeyed. No test running in
// a process can tell a missing fsync from a present one -- Close flushes to the
// operating system and a reopen in the same session reads the data back either
// way. Only power loss separates them, and this is honest about that rather
// than implying the suite covers it.
func TestEveryAcceptSyncsBeforeReturning(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quell.ndjson")
	ctx := context.Background()

	l, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer l.Close()

	for i := 1; i <= 5; i++ {
		if _, err := l.Accept(ctx, envelope(t, "rs", uint64(i*100), 1)); err != nil {
			t.Fatalf("accept %d: %v", i, err)
		}
		if got := l.Syncs(); got != i {
			t.Fatalf("after %d accepts the log was synced %d times; an accept that "+
				"returns before its fsync is the defect this ledger exists to remove", i, got)
		}
	}

	// A redelivery writes nothing, so it must not sync either -- syncing on a
	// duplicate would be pure cost on the most common path there is.
	before := l.Syncs()
	if fresh, err := l.Accept(ctx, envelope(t, "rs", 100, 1)); err != nil || fresh {
		t.Fatalf("redelivery: fresh=%v err=%v", fresh, err)
	}
	if l.Syncs() != before {
		t.Errorf("a duplicate accept synced the log; it wrote nothing to sync")
	}
}

// TestASecondHandleIsRefused is the defect the lock exists to stop, and it is
// worth stating what it cost before there was one.
//
// Two handles keep separate ideas of the end of the file and both write with
// WriteAt, so the second overwrites the first's records at the same offsets.
// Measured on three transactions accepted across two handles:
//
//	a.Len=2 b.Len=1
//	a.Accepted=300 b.Accepted=200   (both reported durable)
//	file holds 1 line for 3 accepted transactions
//	reopen fails: line 1 is complete but does not parse
//
// Every Accept returned success and fsynced. One spliced line survived. And the
// next open -- the restart at which recovery is the whole point -- failed
// permanently. Silent loss AND a bricked ledger, in the component built to make
// both impossible.
func TestASecondHandleIsRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quell.ndjson")

	first, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer first.Close()

	second, err := ledger.OpenFile(path)
	if err == nil {
		second.Close()
		t.Fatal("a second handle was allowed on one ledger; the two would overwrite " +
			"each other's records and leave a file that never opens again")
	}
	if !strings.Contains(err.Error(), "already holds this ledger") {
		t.Errorf("unhelpful refusal: %v", err)
	}

	// And the lock is released on close, or a restart could never take over.
	if err := first.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	third, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("the lock outlived the handle that held it, so a restart cannot "+
			"reopen its own ledger: %v", err)
	}
	third.Close()
}

// TestARecoveredDuplicateIsCountedOnce.
//
// Accept cannot store a logical id twice -- it checks first. RECOVERY can read
// one from a file that holds the same record twice, which a restore, a
// concatenation, or two handles overwriting each other all produce.
//
// Before this, index() overwrote the map and APPENDED to the stream, so Len()
// said one and Since() returned two. Any deletion count taken from Since was
// inflated, and Accept afterwards found the id present and reported "already
// stored" -- so the duplicate was permanent and invisible.
func TestARecoveredDuplicateIsCountedOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quell.ndjson")
	ctx := context.Background()

	l, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := l.Accept(ctx, envelope(t, "rs", 100, 2)); err != nil {
		t.Fatalf("accept: %v", err)
	}
	l.Close()

	// The same record a second time, as a concatenation would leave it.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open to append: %v", err)
	}
	if _, err := f.Write(raw); err != nil {
		t.Fatalf("append: %v", err)
	}
	f.Close()

	reopened, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	envs, err := reopened.Since(ctx, "rs", "1", evidence.Position{}, 0)
	if err != nil {
		t.Fatalf("since: %v", err)
	}
	if len(envs) != reopened.Len() {
		t.Errorf("Len() says %d and Since() returns %d; every count taken from Since "+
			"is inflated by the difference", reopened.Len(), len(envs))
	}
	if len(envs) != 1 {
		t.Errorf("Since() returned %d copies of one transaction", len(envs))
	}
}

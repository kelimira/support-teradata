package ledger

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// TestAFailedSyncLeavesNothingBehind covers the branch no test reached.
//
// An fsync failure needs a full disk or failing hardware, so coverage showed
// the rollback was never executed by anything. What it protects is the one
// promise the ledger makes: Accept returning an error must mean nothing was
// accepted. If the record were indexed and the size advanced before the sync,
// Accepted() would move while Accept reported failure -- and a source
// acknowledging on that would release write-ahead log for evidence that may
// never have reached the disk.
func TestAFailedSyncLeavesNothingBehind(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quell.ndjson")
	ctx := context.Background()

	l, err := OpenFile(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer l.Close()

	good := internalEnvelope(t, 100)
	if _, err := l.Accept(ctx, good); err != nil {
		t.Fatalf("accept: %v", err)
	}

	disk := errors.New("input/output error")
	l.sync = func() error { return disk }

	fresh, err := l.Accept(ctx, internalEnvelope(t, 200))
	if err == nil {
		t.Fatal("Accept succeeded while the fsync failed; the caller would acknowledge " +
			"a position whose evidence may never have reached the disk")
	}
	if !errors.Is(err, disk) {
		t.Errorf("the cause was lost: %v", err)
	}
	if fresh {
		t.Error("Accept reported the transaction newly accepted and then failed")
	}

	// Nothing behind: not in the index, not in the accepted position, not in
	// the file.
	if n := l.Len(); n != 1 {
		t.Errorf("the ledger holds %d transaction(s) after a failed sync, want 1", n)
	}
	pos, ok, err := l.Accepted(ctx, good.SourceID, good.Lineage)
	if err != nil {
		t.Fatalf("accepted: %v", err)
	}
	if !ok || pos.Ordinal != good.Commit.Ordinal {
		t.Errorf("the acknowledgeable position moved to %v on a failed sync; a source "+
			"would release WAL for evidence that was never stored", pos)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if info.Size() != l.size {
		t.Errorf("the file is %d bytes and the ledger believes %d; the failed write "+
			"was not rolled back", info.Size(), l.size)
	}

	// And it still works once the disk does.
	l.sync = l.f.Sync
	if _, err := l.Accept(ctx, internalEnvelope(t, 300)); err != nil {
		t.Errorf("the ledger did not recover after a transient sync failure: %v", err)
	}
}

func internalEnvelope(t *testing.T, ordinal uint64) evidence.Envelope {
	t.Helper()
	ts, err := evidence.NewTimestampFromLayout("2026-08-21T00:00:00.000000Z")
	if err != nil {
		t.Fatalf("timestamp: %v", err)
	}
	v := "row"
	return evidence.Envelope{
		SchemaVersion: "1", SourceID: "rs", SourceType: evidence.SourcePostgreSQL,
		Lineage: "1", TransactionRef: "900",
		Begin:      evidence.Position{Raw: "0/1000", Ordinal: ordinal - 1},
		Commit:     evidence.Position{Raw: "0/2000", Ordinal: ordinal},
		CommitTime: ts,
		Changes: []evidence.Change{{
			Seq: 0, Operation: evidence.OpDelete, Schema: "public", Table: "orders",
			Key: map[string]*string{"id": &v},
		}},
	}
}

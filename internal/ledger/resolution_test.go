package ledger_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
)

// counted is envelope's transaction recorded as counts under a budget.
func counted(t *testing.T, source string, ordinal uint64, rows int, budget int64) evidence.Envelope {
	e := envelope(t, source, ordinal, 0)
	e.Changes = nil
	e.CountsOnly = &evidence.CountsOnly{
		Reason: evidence.ReasonTooLarge, Changes: rows, HeldBytes: int64(rows) * 430, BudgetBytes: budget,
		Relations: []evidence.RelationCount{{Schema: "public", Table: "orders", Deleted: rows}},
	}
	return e
}

func bothLedgers(t *testing.T) map[string]func() ledger.Ledger {
	return map[string]func() ledger.Ledger{
		"memory": func() ledger.Ledger { return ledger.NewMemory() },
		"file": func() ledger.Ledger {
			l, err := ledger.OpenFile(filepath.Join(t.TempDir(), "ledger"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { l.Close() })
			return l
		},
	}
}

// One transaction, recorded as counts by a small task and decoded whole by
// the larger one the customer moved to, or the other way round, is ONE
// transaction redelivered: the ledger keeps what it has and says so. Refused
// as conflicting, the first restart after resizing would stop the agent at
// the first transaction the slot redelivers.
func TestATransactionAtAnotherResolutionIsARedelivery(t *testing.T) {
	ctx := context.Background()
	for name, open := range bothLedgers(t) {
		t.Run(name, func(t *testing.T) {
			for _, c := range []struct {
				name          string
				first, second evidence.Envelope
			}{
				{"counted, then whole", counted(t, "src", 0x2000, 50, 1<<20), envelope(t, "src", 0x2000, 50)},
				{"whole, then counted", envelope(t, "src", 0x2000, 50), counted(t, "src", 0x2000, 50, 1<<20)},
				{"counted under two budgets", counted(t, "src", 0x2000, 50, 1<<20), counted(t, "src", 0x2000, 50, 4<<20)},
			} {
				t.Run(c.name, func(t *testing.T) {
					l := open()
					if fresh, err := l.Accept(ctx, c.first); err != nil || !fresh {
						t.Fatalf("first accept: %v %v", fresh, err)
					}
					fresh, err := l.Accept(ctx, c.second)
					if err != nil {
						t.Fatalf("the same transaction at another resolution was refused: %v", err)
					}
					if fresh {
						t.Error("the second record was stored beside the first")
					}
					got, _, _ := l.Get(ctx, c.first.LogicalID())
					if (got.CountsOnly == nil) != (c.first.CountsOnly == nil) {
						t.Error("the ledger replaced the record it had")
					}
				})
			}
		})
	}
}

// What is compared is which transaction it is. A different transaction under
// the same identity -- another ref, another commit time -- is still refused,
// counts or not: this is an identity collision, which the refusal exists for.
func TestADifferentTransactionUnderTheSameIdentityIsStillRefused(t *testing.T) {
	ctx := context.Background()
	for name, open := range bothLedgers(t) {
		t.Run(name, func(t *testing.T) {
			l := open()
			if _, err := l.Accept(ctx, envelope(t, "src", 0x2000, 50)); err != nil {
				t.Fatal(err)
			}
			other := counted(t, "src", 0x2000, 50, 1<<20)
			other.TransactionRef = "901"
			if _, err := l.Accept(ctx, other); !errors.Is(err, ledger.ErrConflictingEvidence) {
				t.Errorf("another transaction under the same identity was accepted: %v", err)
			}

			l = open()
			if _, err := l.Accept(ctx, counted(t, "src", 0x2000, 50, 1<<20)); err != nil {
				t.Fatal(err)
			}
			whole := envelope(t, "src", 0x2000, 50)
			whole.CommitTime = evidence.NewTimestamp(whole.CommitTime.Time().Add(time.Second))
			if _, err := l.Accept(ctx, whole); !errors.Is(err, ledger.ErrConflictingEvidence) {
				t.Errorf("a transaction committed at another moment was accepted as the same one: %v", err)
			}
		})
	}
}

// A counts-only record survives the process like any other, and reading it
// back gives the same record.
func TestACountedTransactionSurvivesTheProcess(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "ledger")
	l, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	e := counted(t, "src", 0x2000, 1_000_000, 1<<20)
	if _, err := l.Accept(ctx, e); err != nil {
		t.Fatal(err)
	}
	l.Close()

	l, err = ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("reopening a ledger holding a counted transaction: %v", err)
	}
	defer l.Close()
	got, ok, err := l.Get(ctx, e.LogicalID())
	if err != nil || !ok {
		t.Fatalf("get: %v %v", ok, err)
	}
	a, _ := evidence.Marshal(e)
	b, _ := evidence.Marshal(got)
	if string(a) != string(b) {
		t.Errorf("read back\n %s\nwant\n %s", b, a)
	}
	metas, err := l.Meta(ctx, "src", "1", evidence.Position{}, 0)
	if err != nil || len(metas) != 1 || metas[0].Size != len(a) || metas[0].Size > 1024 {
		t.Errorf("a million-row transaction weighs %+v in the index; a window budgets it by what it stores", metas)
	}
}

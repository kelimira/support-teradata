package content

import (
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

// The commits a column's values came from survive Take, so a verdict on the
// column can name the transactions that wrote it. Only the window's own.
func TestTakeKeepsTheCommitsEachColumnCameFrom(t *testing.T) {
	other := Column{"qw.invoices", "total"}
	c := NewCollector(1<<20, 1<<20)
	observe(c, 10, "a")
	c.Observe(map[Column]string{memo: "b", other: "1"})
	c.Commit(20)
	observe(c, 30, "c")
	observe(c, 40, "later window")

	values, _, spans := c.TakeWithCommits(30)
	if len(values[memo]) != 3 {
		t.Fatalf("memo values %v", values[memo])
	}
	if got := spans[memo]; got != (Span{First: 10, Last: 30}) {
		t.Errorf("memo span %+v, want 10..30", got)
	}
	if got := spans[other]; got != (Span{First: 20, Last: 20}) {
		t.Errorf("total span %+v, want 20..20", got)
	}
	_, _, spans = c.TakeWithCommits(40)
	if got := spans[memo]; got != (Span{First: 40, Last: 40}) {
		t.Errorf("the next window's span %+v, want 40..40: an earlier window's commits leaked into it", got)
	}
}

// An encrypted column is placed in the transactions that wrote it, by the
// envelopes of the window; an ordinal the window does not hold is left
// absent rather than guessed, and a column with no span is left alone.
func TestPlaceCommitsNamesTheTransactions(t *testing.T) {
	at := time.Date(2026, 10, 7, 9, 0, 0, 0, time.UTC)
	window := []evidence.Envelope{
		{TransactionRef: "700", Commit: evidence.Position{Raw: "0/A", Ordinal: 10}, CommitTime: evidence.NewTimestamp(at)},
		{TransactionRef: "702", Commit: evidence.Position{Raw: "0/1E", Ordinal: 30}, CommitTime: evidence.NewTimestamp(at.Add(time.Minute))},
	}
	enc := []rules.EncryptedColumn{
		{Relation: memo.Relation, Column: memo.Column, Rows: 3},
		{Relation: "qw.invoices", Column: "total", Rows: 1},
		{Relation: "qw.other", Column: "x", Rows: 1},
	}
	spans := map[Column]Span{memo: {First: 10, Last: 30}, {"qw.invoices", "total"}: {First: 10, Last: 99}}

	got := PlaceCommits(enc, spans, window)
	want := rules.Point{TransactionRef: "700", CommitPosition: "0/A", CommitTime: "2026-10-07T09:00:00.000000Z"}
	if got[0].FirstCommit == nil || *got[0].FirstCommit != want {
		t.Errorf("first commit %+v, want %+v", got[0].FirstCommit, want)
	}
	if got[0].LastCommit == nil || got[0].LastCommit.TransactionRef != "702" || got[0].LastCommit.CommitTime != "2026-10-07T09:01:00.000000Z" {
		t.Errorf("last commit %+v, want transaction 702", got[0].LastCommit)
	}
	if got[1].FirstCommit == nil || got[1].LastCommit != nil {
		t.Errorf("an ordinal outside the window must be absent, not guessed: %+v .. %+v", got[1].FirstCommit, got[1].LastCommit)
	}
	if got[2].FirstCommit != nil || got[2].LastCommit != nil {
		t.Errorf("a column with no span was placed: %+v", got[2])
	}
}

// Placing a column in its transactions is context: the finding id does not move.
func TestCommitsOnAnEncryptedColumnAreNotIdentity(t *testing.T) {
	base := rules.Finding{Detector: rules.DetectorBulkOverwrite, Verdict: rules.VerdictFinding,
		Encrypted: []rules.EncryptedColumn{{Relation: "qw.invoices", Column: "memo", Rows: 3}}}
	placed := base
	placed.Encrypted = []rules.EncryptedColumn{{Relation: "qw.invoices", Column: "memo", Rows: 3,
		FirstCommit: &rules.Point{TransactionRef: "700"}, LastCommit: &rules.Point{TransactionRef: "702"}}}
	if a, b := base.WithIdentity("db").FindingID, placed.WithIdentity("db").FindingID; a != b {
		t.Errorf("first/last commit changed the finding id: %s vs %s", a, b)
	}
}

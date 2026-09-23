package pgoutput_test

import (
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// THE ENVELOPE'S OWN FIELDS, PINNED.
//
// A review ran 18 mutations against 8 controls: all 8 controls died and all 18
// survivors lived. Not because the tests were weak but because of a structural
// gap — golden_test.go pins the decoded MESSAGES, envelope_test.go covers the
// CHANGE contents, and between "the message decoded correctly" and "the envelope
// is valid" sat every field Stream writes, asserted by nothing.
//
// Mutations that survived included: the commit position taken from EndLSN
// instead of CommitLSN (changing every transaction's logical_id, which is
// invariant 3); the commit time shifted by an hour (commit time governs ordering
// and windows, invariant 1); every ordinal off by one; source and lineage
// swapped; the LSN halves printed in the wrong order; and the transaction ref
// emptied, which attribution joins on.
func TestTheEnvelopeFieldsAreExactlyThese(t *testing.T) {
	envs := applyCapture(t)
	if len(envs) != 5 {
		t.Fatalf("produced %d transactions, expected 5", len(envs))
	}

	// Values taken from the captured bytes and cross-checked against the decoded
	// messages in golden_test.go.
	want := []struct {
		xid        string
		commitRaw  string
		commitOrd  uint64
		commitTime string
	}{
		{"18223", "0/2B991CF0", 731454704, "2026-08-20T20:29:03.054263Z"},
		{"18224", "0/2B993E10", 731463184, "2026-08-20T20:29:03.057247Z"},
		{"18225", "0/2B996030", 731471920, "2026-08-20T20:29:50.085336Z"},
		{"18226", "0/2B9981B8", 731480504, "2026-08-20T20:29:50.087036Z"},
		{"18227", "0/2B9A1B28", 731519784, "2026-08-20T20:29:50.093008Z"},
	}

	for i, w := range want {
		e := envs[i]
		if e.SchemaVersion != evidence.SchemaVersion {
			t.Errorf("txn %d schema version is %q", i, e.SchemaVersion)
		}
		if e.SourceID != "qw" {
			t.Errorf("txn %d source is %q, expected qw", i, e.SourceID)
		}
		if e.Lineage != "1" {
			t.Errorf("txn %d lineage is %q, expected 1", i, e.Lineage)
		}
		if e.SourceType != evidence.SourcePostgreSQL {
			t.Errorf("txn %d source type is %q", i, e.SourceType)
		}
		if e.TransactionRef != w.xid {
			t.Errorf("txn %d ref is %q, expected %q", i, e.TransactionRef, w.xid)
		}
		if e.Commit.Ordinal != w.commitOrd {
			t.Errorf("txn %d commit ordinal is %d, expected %d", i, e.Commit.Ordinal, w.commitOrd)
		}
		if e.Commit.Raw != w.commitRaw {
			t.Errorf("txn %d commit raw is %q, expected %q", i, e.Commit.Raw, w.commitRaw)
		}
		if got := e.CommitTime.Time().UTC().Format("2006-01-02T15:04:05.000000Z"); got != w.commitTime {
			t.Errorf("txn %d commit time is %s, expected %s", i, got, w.commitTime)
		}
		// Begin equals Commit on this protocol — pgoutput's Begin message carries
		// the transaction's FINAL lsn, which is its commit lsn, and there is no
		// separate begin position. Asserted rather than skipped: a field nothing
		// checks is a field that can be quietly dropped, and this one was.
		if e.Begin.Ordinal != w.commitOrd {
			t.Errorf("txn %d begin ordinal is %d, expected %d (pgoutput's begin carries the commit lsn)",
				i, e.Begin.Ordinal, w.commitOrd)
		}
		if e.Begin.Raw != w.commitRaw {
			t.Errorf("txn %d begin raw is %q, expected %q", i, e.Begin.Raw, w.commitRaw)
		}

		// Every change carries the relation OID it was decoded against. It is the
		// only link back to the Relation message that named the table.
		for j, c := range e.Changes {
			if c.RelationOID == 0 {
				t.Errorf("txn %d change %d carries no relation OID", i, j)
			}
		}

		// The logical id is what deduplication and cross-reference key on. It is
		// derived from source, lineage and the commit ordinal, so any of those
		// being wrong shows up here too.
		if e.LogicalID() == "" {
			t.Errorf("txn %d has no logical id", i)
		}
	}

	// Ordinals strictly increase, so a source cannot acknowledge out of order.
	for i := 1; i < len(envs); i++ {
		if envs[i].Commit.Ordinal <= envs[i-1].Commit.Ordinal {
			t.Errorf("txn %d ordinal %d does not exceed txn %d's %d",
				i, envs[i].Commit.Ordinal, i-1, envs[i-1].Commit.Ordinal)
		}
	}
}

// The LSN rendering is what gets handed back to the engine. High half first,
// uppercase hex, slash-separated — PostgreSQL's own format.
func TestLSNsAreRenderedInPostgresFormat(t *testing.T) {
	envs := applyCapture(t)
	for i, e := range envs {
		if e.Commit.Raw == "" {
			t.Errorf("txn %d has no raw commit position", i)
			continue
		}
		// 0/2B991CF0: the high half is zero here, and the low half must carry the
		// whole ordinal. Reversed halves would render 2B991CF0/0.
		if got, want := e.Commit.Raw, lsnOf(e.Commit.Ordinal); got != want {
			t.Errorf("txn %d raw is %q, expected %q", i, got, want)
		}
	}
}

func lsnOf(v uint64) string {
	const hex = "0123456789ABCDEF"
	render := func(x uint32) string {
		if x == 0 {
			return "0"
		}
		var b []byte
		for x > 0 {
			b = append([]byte{hex[x&0xF]}, b...)
			x >>= 4
		}
		return string(b)
	}
	return render(uint32(v>>32)) + "/" + render(uint32(v))
}

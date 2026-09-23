package features_test

import (
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
)

func txAt(min int, ops ...evidence.Change) evidence.Envelope {
	for i := range ops {
		ops[i].Seq = i
	}
	return evidence.Envelope{
		Changes:    ops,
		Commit:     evidence.Position{Ordinal: uint64(min + 1)},
		CommitTime: evidence.NewTimestamp(time.Date(2026, 8, 20, 2, min, 0, 0, time.UTC)),
	}
}

func chg(op evidence.Operation, schema, table, key string) evidence.Change {
	c := evidence.Change{Operation: op, Schema: schema, Table: table}
	if key != "" {
		k := key
		c.Key = map[string]*string{"id": &k}
	}
	return c
}

// A reseed that cycles removes several times its own table, and reported exactly
// what a single total deletion reports. The multiple IS the discriminating fact,
// and clamping erased it silently — the same shape as the impossibility CLAUDE.md
// records at #59, one level up.
func TestAClampedProportionSaysSo(t *testing.T) {
	var envs []evidence.Envelope
	for i := 0; i < 400; i++ {
		envs = append(envs, txAt(i, chg(evidence.OpDelete, "public", "t", string(rune('a'+i%26))+string(rune('0'+i/26)))))
	}
	s := features.Compute(envs, map[string]int{"public.t": 100})

	if s.Proportion != 1 {
		t.Fatalf("proportion is %v, expected the clamped ceiling of 1", s.Proportion)
	}
	if !s.ProportionClamped {
		t.Error("400 deletions against a table of 100 did not report itself as clamped")
	}
	for _, d := range s.Destroyed {
		if d.Relation != "public.t" {
			continue
		}
		if !d.Clamped {
			t.Error("the relation's own breakdown does not report the clamp")
		}
		// The per-relation proportion is clamped too. The window-level one has
		// its own clamp, so asserting only that leaves the per-relation clamp
		// removable without any test noticing.
		if d.Proportion != 1 {
			t.Errorf("the relation's proportion is %v, expected the clamped ceiling of 1", d.Proportion)
		}
	}

	// A genuine total deletion is NOT clamped, which is the distinction.
	var exact []evidence.Envelope
	for i := 0; i < 100; i++ {
		exact = append(exact, txAt(i, chg(evidence.OpDelete, "public", "t", string(rune('a'+i%26))+string(rune('0'+i/26)))))
	}
	e := features.Compute(exact, map[string]int{"public.t": 100})
	if e.Proportion != 1 {
		t.Fatalf("an exact total deletion reports %v", e.Proportion)
	}
	if e.ProportionClamped {
		t.Error("an exact total deletion reported itself as clamped")
	}
}

// prefix_extent is the highest deleted key as a fraction of the highest key the
// relation reaches, and internal/capture declares its domain 0..1. Negative
// primary keys are legal and used for sentinel rows, and hi/top went below zero
// for them while still reporting key_shape_known.
func TestPrefixExtentIsNeverNegative(t *testing.T) {
	envs := []evidence.Envelope{
		txAt(0, chg(evidence.OpInsert, "s", "t", "50")),
		txAt(1, chg(evidence.OpDelete, "s", "t", "-100")),
		txAt(2, chg(evidence.OpDelete, "s", "t", "-50")),
		txAt(3, chg(evidence.OpDelete, "s", "t", "-1")),
	}
	s := features.Compute(envs, nil)
	if s.PrefixExtent < 0 {
		t.Errorf("prefix extent is %v; the feature has no reading below zero and its declared domain is 0..1", s.PrefixExtent)
	}
	for _, d := range s.Destroyed {
		if d.PrefixExtent < 0 {
			t.Errorf("%s reports a negative prefix extent %v", d.Relation, d.PrefixExtent)
		}
	}
}

// destructive_share is deletes AND truncates over all changes. Dropping truncates
// makes a pure truncate attack report a destructive share of zero — mal-04 is
// exactly that scenario.
func TestDestructiveShareCountsTruncates(t *testing.T) {
	envs := []evidence.Envelope{
		txAt(0, chg(evidence.OpTruncate, "s", "t", "")),
		txAt(1, chg(evidence.OpInsert, "s", "t", "1")),
	}
	s := features.Compute(envs, nil)
	if s.DestructiveShare == 0 {
		t.Error("a window containing a truncate reports a destructive share of zero")
	}
	if s.DestructiveShare != 0.5 {
		t.Errorf("destructive share is %v, expected 0.5 (one truncate, one insert)", s.DestructiveShare)
	}
}

// refill returns 0 when nothing was deleted, and that zero is UNDEFINED rather
// than measured. The sentinel must not be a value a real run can produce as a
// reload signal.
func TestRefillIsZeroWhenNothingWasDeleted(t *testing.T) {
	envs := []evidence.Envelope{
		txAt(0, chg(evidence.OpTruncate, "s", "t", "")),
		txAt(1, chg(evidence.OpInsert, "s", "t", "1")),
	}
	if got := features.Compute(envs, nil).RefillRatio; got != 0 {
		t.Errorf("refill ratio is %v for a run with no deletions; the sentinel is 0", got)
	}
}

// A truncate is refilled only by inserts that FOLLOW it. Inserts before a
// truncate are not a reload of it — the same order-blindness the design
// documents at length for refill, on the suppressor path.
func TestATruncateIsNotRefilledByEarlierInserts(t *testing.T) {
	before := []evidence.Envelope{
		txAt(0, chg(evidence.OpInsert, "s", "t", "1")),
		txAt(1, chg(evidence.OpTruncate, "s", "t", "")),
	}
	if features.Compute(before, nil).RefillAfterTruncate {
		t.Error("inserts occurring BEFORE a truncate were counted as refilling it")
	}

	after := []evidence.Envelope{
		txAt(0, chg(evidence.OpTruncate, "s", "t", "")),
		txAt(1, chg(evidence.OpInsert, "s", "t", "1")),
	}
	if !features.Compute(after, nil).RefillAfterTruncate {
		t.Error("inserts following a truncate were not counted as refilling it")
	}
}

// median_gap is a MEDIAN. It is the top-ranked difference in two of the pairs the
// design draws conclusions from, and swapping it for a mean changes every
// published figure — the design's headline 15771 vs 62 becomes 40263 vs 63.
func TestMedianGapIsAMedianNotAMean(t *testing.T) {
	// Gaps of 1, 1, 1, 1, 96 minutes: median 1, mean 20.
	envs := []evidence.Envelope{
		txAt(0, chg(evidence.OpDelete, "s", "t", "1")),
		txAt(1, chg(evidence.OpDelete, "s", "t", "2")),
		txAt(2, chg(evidence.OpDelete, "s", "t", "3")),
		txAt(3, chg(evidence.OpDelete, "s", "t", "4")),
		txAt(4, chg(evidence.OpDelete, "s", "t", "5")),
		txAt(100, chg(evidence.OpDelete, "s", "t", "6")),
	}
	got := features.Compute(envs, nil).MedianGap
	if got != 60 {
		t.Errorf("median gap is %v seconds, expected 60 — a mean over these gaps would be far larger", got)
	}
}

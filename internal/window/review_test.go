package window_test

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/judge"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/window"
)

func change(ordinal uint64, at time.Time, op evidence.Operation, table string, first, n int) evidence.Envelope {
	e := evidence.Envelope{
		SchemaVersion: evidence.SchemaVersion, SourceID: "db", SourceType: evidence.SourcePostgreSQL, Lineage: "db-1",
		TransactionRef: strconv.FormatUint(ordinal, 10),
		Begin:          evidence.Position{Raw: fmt.Sprintf("0/%X", ordinal), Ordinal: ordinal},
		Commit:         evidence.Position{Raw: fmt.Sprintf("0/%X", ordinal), Ordinal: ordinal},
		CommitTime:     evidence.NewTimestamp(at),
	}
	for i := range n {
		v := strconv.Itoa(first + i)
		c := evidence.Change{Seq: i, Operation: op, Schema: "public", Table: table, Key: map[string]*string{"id": &v}}
		if op == evidence.OpInsert {
			c.New = c.Key
		}
		e.Changes = append(e.Changes, c)
	}
	return e
}

// A learned profile can suppress the combined run of a window and what came
// after it, but nothing that came after explained anything: the finding must
// stand. Only a refill resolves a finding on review.
func TestALearnedProfileAloneDoesNotExplainAFindingOnReview(t *testing.T) {
	cfg := rules.DefaultConfig()
	cfg.SizesAreCounts = true
	sizes := map[string]int{"public.leases": 3}
	emptying := func(ordinal uint64, at time.Time) judge.Window {
		return judge.Window{SourceID: "db", SizesBefore: sizes, Config: cfg,
			Envelopes: []evidence.Envelope{change(ordinal, at, evidence.OpDelete, "leases", int(ordinal)*10, 3)}}
	}

	p := rules.NewProfile(48 * time.Hour)
	for i := range 4 {
		w := emptying(uint64(i+1), t0.Add(time.Duration(i)*time.Hour))
		for _, f := range judge.Findings(w) {
			if f.Detector == rules.DetectorBulkDeletion && !p.Observe(f, uint64(i+1), t0.Add(time.Duration(i)*time.Hour), cfg.ProportionThreshold) {
				t.Fatalf("window %d was not learned: %s", i, f.Explanation)
			}
		}
	}
	p.Observe(rules.Finding{}, 99, t0.Add(72*time.Hour), cfg.ProportionThreshold) // ends learning

	original := emptying(100, t0.Add(80*time.Hour))
	original.Config.Profile = p
	later := []evidence.Envelope{change(101, t0.Add(80*time.Hour+time.Minute), evidence.OpInsert, "audit", 1, 2)}

	// Positive control: the combined run IS suppressed, by the profile alone.
	combined := original
	combined.Envelopes = append(append([]evidence.Envelope(nil), original.Envelopes...), later...)
	suppressedByProfileOnly := false
	for _, f := range judge.Findings(combined) {
		if f.Detector == rules.DetectorBulkDeletion {
			by := f.SuppressedBy()
			suppressedByProfileOnly = f.Verdict == rules.VerdictSuppressed && len(by) == 1 && by[0] == "learned-turnover"
			if !suppressedByProfileOnly {
				t.Fatalf("the combined run is not the case under test: %s %v %s", f.Verdict, by, f.Explanation)
			}
		}
	}
	if !suppressedByProfileOnly {
		t.Fatal("no deletion finding for the combined run")
	}

	if f, ok := window.Explained(original, later); ok {
		t.Errorf("the learned profile resolved a finding on review: %s", f.Explanation)
	}
}

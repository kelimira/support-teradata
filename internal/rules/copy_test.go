// The third detector: rows copied INTO a relation.
//
// The narrowest claim of the three. Quell cannot see a SELECT -- the
// write-ahead log carries writes -- so what it detects is the copy LANDING,
// which is the step that has to happen before bulk data leaves a database.
package rules_test

import (
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/features"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/signal"
)

func copied(rel string, rows, txns int) features.Set {
	return features.Set{Copied: []features.RelationCopy{
		{Relation: rel, RowsInserted: rows, Transactions: txns}}}
}

func copyCeiling(rel string, n int) rules.Config {
	c := rules.DefaultConfig()
	c.CopyLimits = map[string]int{rel: n}
	return c
}

// THE CASE THE DETECTOR EXISTS FOR: a staging table filling in one transaction.
func TestABulkCopyBeyondTheCeilingIsAFinding(t *testing.T) {
	f := copied("staging.export", 48000, 1)

	// The other two detectors must stay quiet: nothing was deleted or rewritten.
	if d := rules.Evaluate(f, rules.DefaultConfig()); d.Verdict == rules.VerdictFinding {
		t.Errorf("the deletion detector fired on a window that only inserted: %v", d.Verdict)
	}
	if o := rules.EvaluateOverwrite(f, rules.DefaultConfig()); o.Verdict == rules.VerdictFinding {
		t.Errorf("the overwrite detector fired on a window that only inserted: %v", o.Verdict)
	}

	got := rules.EvaluateCopy(f, copyCeiling("staging.export", 100))
	if got.Verdict != rules.VerdictFinding {
		t.Fatalf("verdict is %q, expected a finding: 48000 rows against a declared 100", got.Verdict)
	}
	if got.Severity != rules.SeverityHigh {
		t.Errorf("severity is %q, expected high", got.Severity)
	}
	// The claim has to stay narrow. Saying data was exfiltrated is not something
	// this stream can support, and is the overclaim this project keeps fixing.
	if !strings.Contains(got.Explanation, "not the read") {
		t.Errorf("the explanation does not say what Quell cannot see: %s", got.Explanation)
	}
}

// An ETL reload is exactly this shape and is ordinary work, so a table nobody
// declared a ceiling for is not a finding.
func TestAnUndeclaredBulkLoadIsNotAFinding(t *testing.T) {
	if got := rules.EvaluateCopy(copied("analytics.fact", 500000, 1), rules.DefaultConfig()); got.Verdict == rules.VerdictFinding {
		t.Errorf("a bulk load into an undeclared table produced a finding: %s", got.Explanation)
	}
}

// Within the ceiling is ordinary work, whatever the volume.
func TestACopyWithinTheCeilingIsNotAFinding(t *testing.T) {
	if got := rules.EvaluateCopy(copied("staging.export", 90, 3), copyCeiling("staging.export", 100)); got.Verdict == rules.VerdictFinding {
		t.Errorf("90 rows against a ceiling of 100 produced a finding: %s", got.Explanation)
	}
}

// Three detectors, three ids, three findings the platform can hold at once.
func TestTheThreeDetectorsAreDistinguishable(t *testing.T) {
	f := copied("staging.export", 48000, 1)
	c := copyCeiling("staging.export", 100)

	cp := rules.EvaluateCopy(f, c).WithIdentity("src")
	del := rules.Evaluate(unsized(900), limits(500)).WithIdentity("src")
	ow := rules.EvaluateOverwrite(rewrote("identity.users", 900, 1000),
		ceiling("identity.users", 500)).WithIdentity("src")

	ids := map[string]bool{del.FindingID: true, ow.FindingID: true, cp.FindingID: true}
	if len(ids) != 3 {
		t.Errorf("three detectors produced %d distinct finding ids", len(ids))
	}
	s, ok := signal.FromFinding(cp)
	if !ok {
		t.Fatal("no signal from a high copy finding")
	}
	if s.DetectorID != rules.DetectorBulkCopy {
		t.Errorf("signal names %q", s.DetectorID)
	}
	if !strings.Contains(s.CorrelationKey, "staging.export") {
		t.Errorf("correlation key %q names no relation", s.CorrelationKey)
	}
}

// The copy ceiling is its own map: receiving rows and losing them are different
// sentences about a table.
func TestTheOtherCeilingsDoNotGovernCopies(t *testing.T) {
	c := rules.DefaultConfig()
	c.Limits = map[string]int{"staging.export": 100}
	c.RewriteLimits = map[string]int{"staging.export": 100}
	if got := rules.EvaluateCopy(copied("staging.export", 48000, 1), c); got.Verdict == rules.VerdictFinding {
		t.Errorf("a deletion or rewrite ceiling raised a copy finding: %s", got.Explanation)
	}
}

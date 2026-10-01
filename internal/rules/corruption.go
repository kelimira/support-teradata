package rules

import (
	"fmt"
	"sort"
)

const DetectorCorruption = "quell.corruption"

// CorruptedColumn reports confirmed damaged values in a bounded sample of
// replicated writes. Values are counts of damaged column values, not distinct
// database rows. No clean claim follows from absence in a sample.
type CorruptedColumn struct {
	Relation string `json:"relation"`
	Column   string `json:"column"`
	Values   int    `json:"values"`
	Sampled  bool   `json:"sampled"`
}

// EvaluateCorruption is independent of bulk thresholds and benign rewrite
// patterns: one integrity failure is enough to report corruption.
func EvaluateCorruption(columns []CorruptedColumn) (Finding, bool) {
	valid := make([]CorruptedColumn, 0, len(columns))
	rels := map[string]bool{}
	n := 0
	for _, c := range columns {
		if c.Values <= 0 || c.Relation == "" || c.Column == "" {
			continue
		}
		valid = append(valid, c)
		rels[c.Relation] = true
		n += c.Values
	}
	if n == 0 {
		return Finding{}, false
	}
	sort.Slice(valid, func(i, j int) bool {
		if valid[i].Relation != valid[j].Relation {
			return valid[i].Relation < valid[j].Relation
		}
		return valid[i].Column < valid[j].Column
	})
	relations := make([]string, 0, len(rels))
	for r := range rels {
		relations = append(relations, r)
	}
	sort.Strings(relations)
	return Finding{
		RulesetVersion: RulesetVersion, FeatureVersion: FeatureVersion,
		Detector: DetectorCorruption, Verdict: VerdictFinding, Severity: SeverityHigh,
		Relations: relations, RelationsTouched: relations, Corrupted: valid,
		Explanation: fmt.Sprintf("Corruption confirmed in %d sampled column value(s) from replicated inserts or updates. This does not establish that unscanned values are clean.", n),
		Checks:      []Check{{Name: "content-integrity", Applied: true, Raises: true, Detail: "ED confirmed corruption in complete stored values"}},
	}, true
}

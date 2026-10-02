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
	Relation  string   `json:"relation"`
	Column    string   `json:"column"`
	Values    int      `json:"values"`
	Sampled   bool     `json:"sampled"`
	RowsKnown bool     `json:"-"`
	RowIDs    []string `json:"-"`
	Commits   []uint64 `json:"-"`
}

// EvaluateCorruption is independent of bulk thresholds and benign rewrite
// patterns: one integrity failure is enough to report corruption.
func EvaluateCorruption(columns []CorruptedColumn) (Finding, bool) {
	valid := make([]CorruptedColumn, 0, len(columns))
	rels := map[string]bool{}
	n := 0
	rows := map[string]bool{}
	known := true
	for _, c := range columns {
		if c.Values <= 0 || c.Relation == "" || c.Column == "" {
			continue
		}
		valid = append(valid, c)
		rels[c.Relation] = true
		n += c.Values
		known = known && c.RowsKnown
		for _, row := range c.RowIDs {
			rows[c.Relation+"/"+row] = true
		}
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
	var rowCount *int
	if known {
		n := len(rows)
		rowCount = &n
	}
	return Finding{
		RulesetVersion: RulesetVersion, FeatureVersion: FeatureVersion,
		Detector: DetectorCorruption, Verdict: VerdictFinding, Severity: SeverityHigh,
		Relations: relations, RelationsTouched: relations, Corrupted: valid, RowsCorrupted: rowCount,
		Explanation: fmt.Sprintf("Corruption confirmed in %d sampled column value(s) from replicated inserts or updates. This does not establish that unscanned values are clean.", n),
		Checks:      []Check{{Name: "content-integrity", Applied: true, Raises: true, Detail: "ED confirmed corruption in complete stored values"}},
	}, true
}

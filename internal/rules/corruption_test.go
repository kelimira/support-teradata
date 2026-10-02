package rules

import "testing"

func TestCorruptionCountsDistinctIdentifiedRowsAcrossColumns(t *testing.T) {
	f, ok := EvaluateCorruption([]CorruptedColumn{
		{Relation: "public.documents", Column: "a", Values: 3, RowsKnown: true, RowIDs: []string{"one", "two"}},
		{Relation: "public.documents", Column: "b", Values: 2, RowsKnown: true, RowIDs: []string{"one", "two"}},
	})
	if !ok || f.RowsCorrupted == nil || *f.RowsCorrupted != 2 {
		t.Fatalf("deduplicated affected rows: %+v", f)
	}
	f, ok = EvaluateCorruption([]CorruptedColumn{{Relation: "public.documents", Column: "a", Values: 2}})
	if !ok || f.RowsCorrupted != nil {
		t.Fatalf("unknown row identities must remain unknown: %+v", f)
	}
}

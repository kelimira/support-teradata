package judge_test

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/corpus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/judge"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

const (
	corpusDir = "../../testdata/corpus"
	goldenDir = "testdata/findings"
)

var update = flag.Bool("update", false, "rewrite the golden findings")

// Each case is one verdict a server and its UI must be able to show. The
// golden files are the detectors' real output over the corpus, so a fixture
// built from them can never show a finding the rules could not have produced.
//
//	go test ./internal/judge -update
var cases = []struct {
	name     string
	scenario string
	detector string
	verdict  rules.Verdict
	shape    func(sc corpus.Entry, w *judge.Window)
}{
	{
		name: "bulk-deletion-finding", scenario: "mal-01-mass-delete",
		detector: rules.DetectorBulkDeletion, verdict: rules.VerdictFinding,
	},
	{
		name: "bulk-deletion-suppressed-reload", scenario: "ben-12-etl-reload-later-transaction",
		detector: rules.DetectorBulkDeletion, verdict: rules.VerdictSuppressed,
	},
	{
		name: "bulk-deletion-undecidable-no-sizes", scenario: "mal-01-mass-delete",
		detector: rules.DetectorBulkDeletion, verdict: rules.VerdictUndecidable,
		shape: func(_ corpus.Entry, w *judge.Window) { w.SizesBefore, w.SizesAfter = nil, nil },
	},
	{
		name: "observation-with-gap-partition-drop", scenario: "mal-16-partition-drop",
		detector: rules.DetectorBulkDeletion, verdict: rules.VerdictObservationWithGap,
	},
	{
		name: "bulk-overwrite-finding", scenario: "mal-14-in-place-overwrite",
		detector: rules.DetectorBulkOverwrite, verdict: rules.VerdictFinding,
		shape: func(sc corpus.Entry, w *judge.Window) { w.Config.RewriteLimits = ceilings(sc, 100) },
	},
	{
		name: "corruption-finding", scenario: "mal-14-in-place-overwrite",
		detector: rules.DetectorCorruption, verdict: rules.VerdictFinding,
		shape: func(_ corpus.Entry, w *judge.Window) {
			w.Config.Corrupted = []rules.CorruptedColumn{{Relation: "public.accounts", Column: "document", Values: 2, Sampled: true}}
		},
	},
	{
		name: "bulk-copy-finding", scenario: "mal-05-ransom-note",
		detector: rules.DetectorBulkCopy, verdict: rules.VerdictFinding,
		shape: func(sc corpus.Entry, w *judge.Window) { w.Config.CopyLimits = ceilingsForTouched(w, 0) },
	},
	{
		// The same 95% deletion, in a transaction too large for the agent to
		// hold: judged from its counts, and still a finding.
		name: "bulk-deletion-finding-from-counts", scenario: "mal-01-mass-delete",
		detector: rules.DetectorBulkDeletion, verdict: rules.VerdictFinding,
		shape: func(_ corpus.Entry, w *judge.Window) { w.Envelopes = countedAll(w.Envelopes) },
	},
	{
		name: "oversized-transaction-observation", scenario: "mal-01-mass-delete",
		detector: rules.DetectorOversizedTransaction, verdict: rules.VerdictUndecidable,
		shape: func(_ corpus.Entry, w *judge.Window) { w.Envelopes = countedAll(w.Envelopes) },
	},
}

func TestFindingsAgainstTheCorpus(t *testing.T) {
	manifest, err := corpus.LoadManifest(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	entries := map[string]corpus.Entry{}
	for _, e := range manifest.Scenarios {
		entries[e.ScenarioID] = e
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sc, ok := entries[tc.scenario]
			if !ok {
				t.Fatalf("scenario %s is not in the corpus", tc.scenario)
			}

			w := judge.Window{
				SourceID:    "db-prod-01",
				Envelopes:   readScenario(t, tc.scenario),
				SizesBefore: sc.Tables,
				ClosedBy:    "idle 1m0s",
				Config:      rules.DefaultConfig(),
			}
			w.Config.SizesAreCounts = true
			if len(sc.TablesAfter) > 0 {
				w.SizesAfter = merged(sc.Tables, sc.TablesAfter)
			}
			if tc.shape != nil {
				tc.shape(sc, &w)
			}

			var got *rules.Finding
			for _, f := range judge.Findings(w) {
				if f.Detector == tc.detector {
					got = &f
					break
				}
			}
			if got == nil {
				t.Fatalf("detector %s returned nothing", tc.detector)
			}
			if got.Verdict != tc.verdict {
				t.Errorf("verdict = %s, want %s: %s", got.Verdict, tc.verdict, got.Explanation)
			}
			if got.WindowClosedBy != "idle 1m0s" {
				t.Errorf("window_closed_by = %q, want idle 1m0s", got.WindowClosedBy)
			}
			if got.FindingID == "" {
				t.Error("finding has no id")
			}

			path := filepath.Join(goldenDir, tc.name+".json")
			actual, err := json.MarshalIndent(got, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			actual = append(actual, '\n')
			if *update {
				if err := os.MkdirAll(goldenDir, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, actual, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("missing golden; run with -update: %v", err)
			}
			if !jsonEqual(t, want, actual) {
				t.Errorf("finding differs from %s:\n%s", path, actual)
			}
		})
	}
}

// The deletion finding is always present, because "nothing was destroyed" is
// an answer. The other two detectors speak only when they have something to say.
func TestAQuietWindowReportsOnlyTheDeletionDetector(t *testing.T) {
	findings := judge.Findings(judge.Window{
		SourceID:  "db-prod-01",
		Envelopes: readScenario(t, "ben-09-soft-delete-sweep"),
		Config:    rules.DefaultConfig(),
	})
	if len(findings) == 0 {
		t.Fatal("no findings at all; the deletion verdict is always returned")
	}
	if findings[0].Detector != rules.DetectorBulkDeletion {
		t.Errorf("first finding is from %s, want %s", findings[0].Detector, rules.DetectorBulkDeletion)
	}
}

func jsonEqual(t *testing.T, a, b []byte) bool {
	t.Helper()
	var x, y any
	if err := json.Unmarshal(a, &x); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &y); err != nil {
		t.Fatal(err)
	}
	return reflect.DeepEqual(x, y)
}

func readScenario(t *testing.T, id string) []evidence.Envelope {
	t.Helper()
	f, err := os.Open(filepath.Join(corpusDir, id+".ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	envelopes, err := evidence.ReadNDJSON(f)
	if err != nil {
		t.Fatal(err)
	}
	return envelopes
}

func ceilings(sc corpus.Entry, n int) map[string]int {
	out := make(map[string]int, len(sc.Tables))
	for rel := range sc.Tables {
		out[rel] = n
	}
	return out
}

// ceilingsForTouched declares a ceiling on every relation the window inserts
// into, including ones the manifest gives no size for: a table an attacker
// created is exactly the table nobody sized.
func ceilingsForTouched(w *judge.Window, n int) map[string]int {
	out := map[string]int{}
	for _, e := range w.Envelopes {
		for _, c := range e.Changes {
			if c.Operation == evidence.OpInsert {
				out[c.Schema+"."+c.Table] = n
			}
		}
	}
	return out
}

func merged(before, after map[string]int) map[string]int {
	out := make(map[string]int, len(before))
	for rel, n := range before {
		out[rel] = n
	}
	for rel, n := range after {
		out[rel] = n
	}
	return out
}

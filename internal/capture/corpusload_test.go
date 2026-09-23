package capture_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/capture"
	"github.com/elastio/database-monitoring-agent/internal/corpus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

const corpusDir = "../../testdata/corpus"

func TestTheAuthoredCorpusLoadsAndCoversFeatures(t *testing.T) {
	sets, err := capture.LoadCorpusFeatures(corpusDir)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(sets) < 20 {
		t.Errorf("loaded %d scenarios; the corpus has more than that", len(sets))
	}

	// Which features the corpus can actually be compared on is a property worth
	// pinning: a feature no scenario computes is one this comparison is blind
	// to, and that should surface as a decision rather than as silence.
	for name, r := range capture.Ranges(sets) {
		t.Logf("%-18s %d admissible / %d not, range %g..%g", name, r.Scenarios, r.Inadmissible, r.Min, r.Max)
	}
}

// The corpus ranges docs/design/testing.md §8.2.2 publishes, pinned.
//
// This project's most recurrent failure is a published measured number that has
// quietly stopped being true, and until this test existed NOTHING asserted these
// figures: a mutation that computed key shape without an observed key range —
// which changes what four of these six ranges describe — left the entire suite
// green while moving `prefix_extent` from 0.002..0.92 to 0.002..1 across 16
// scenarios instead of 6.
//
// A number here moving is not a failure to fix by editing this table. It means a
// figure the design publishes has changed, and the design changes with it, in the
// same commit.
func TestThePublishedCorpusRangesHold(t *testing.T) {
	sets, err := capture.LoadCorpusFeatures(corpusDir)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	want := map[string]capture.Range{
		"destructive_share": {Min: 0, Max: 1, Scenarios: 27, Inadmissible: 0},
		"modal_share":       {Min: 0.111, Max: 1, Scenarios: 23, Inadmissible: 4},
		// 0..0 since #65, and the zero is the point rather than a rounding of
		// something. refill_ratio counts IDENTITIES now -- which rows left and
		// which came back -- and no corpus scenario returns a row it deleted, so
		// the discriminator fires on nothing the corpus contains. It can only
		// fail to suppress. See docs/design/testing.md; the positive case is
		// missing from the corpus and is filed.
		"refill_ratio":  {Min: 0, Max: 0, Scenarios: 19, Inadmissible: 8},
		"proportion":    {Min: 0.008, Max: 1, Scenarios: 23, Inadmissible: 4},
		"prefix_extent": {Min: 0.002, Max: 1, Scenarios: 7, Inadmissible: 20},
		"key_density":   {Min: 0.115, Max: 2, Scenarios: 7, Inadmissible: 20},
	}
	got := capture.Ranges(sets)
	if len(got) != len(want) {
		t.Errorf("the comparison covers %d features, the published table names %d", len(got), len(want))
	}
	for name, w := range want {
		g, ok := got[name]
		if !ok {
			t.Errorf("%s is no longer compared at all", name)
			continue
		}
		if g.Min != w.Min || g.Max != w.Max || g.Scenarios != w.Scenarios || g.Inadmissible != w.Inadmissible {
			t.Errorf("%s is %g..%g over %d scenarios (%d inadmissible); §8.2.2 publishes %g..%g over %d (%d inadmissible)",
				name, g.Min, g.Max, g.Scenarios, g.Inadmissible, w.Min, w.Max, w.Scenarios, w.Inadmissible)
		}
	}
}

// An empty corpus must be refused, not silently agreed with.
//
// The first version of this test passed a bare t.TempDir(), which has no
// manifest.json, so LoadManifest failed first and the refusal it is named for
// was never reached — deleting that refusal entirely left this test green. The
// manifest is written here so the guard is what actually runs.
func TestACorpusWithAManifestButNoScenariosIsRefused(t *testing.T) {
	dir := t.TempDir()
	writeManifest(t, dir, 0)

	_, err := capture.LoadCorpusFeatures(dir)
	if err == nil {
		t.Fatal("a corpus with no scenario files loaded without error")
	}
	if !strings.Contains(err.Error(), "no scenarios") {
		t.Errorf("refused for the wrong reason, so the empty-corpus guard was not what ran: %v", err)
	}
}

// A missing manifest is a different refusal, and both must exist.
func TestADirectoryWithNoManifestIsRefused(t *testing.T) {
	if _, err := capture.LoadCorpusFeatures(t.TempDir()); err == nil {
		t.Fatal("a directory with no manifest loaded without error")
	}
}

// A partial corpus is more dangerous than an empty one: it still produces a
// confident-looking report, and every difference in it is an artefact of the
// scenarios that are missing. Measured before this guard existed: a directory
// holding the full manifest and one scenario file yielded four OUTSIDE verdicts
// and exit 0.
func TestAPartialCorpusIsRefused(t *testing.T) {
	dir := t.TempDir()
	writeManifest(t, dir, 3)
	writeScenario(t, dir, "s0")

	_, err := capture.LoadCorpusFeatures(dir)
	if err == nil {
		t.Fatal("a corpus with 1 of 3 scenario files loaded without error")
	}
	if !strings.Contains(err.Error(), "missing: [s1 s2]") {
		t.Errorf("the refusal does not name the missing scenarios: %v", err)
	}
}

// The manifest supplies the table sizes that make `proportion` computable.
// Dropping that wiring silently turns proportion from 20-admissible to
// 0-admissible on the real corpus, and nothing noticed.
func TestTableSizesFromTheManifestReachTheFeatures(t *testing.T) {
	sets, err := capture.LoadCorpusFeatures(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	r := capture.Ranges(sets)["proportion"]
	if r.Scenarios == 0 {
		t.Fatal("no scenario computed a proportion; the manifest's table sizes are not reaching features.Compute")
	}
	if r.Scenarios < 20 {
		t.Errorf("only %d scenarios computed a proportion; expected at least 20", r.Scenarios)
	}
}

// A corpus that loads fewer scenarios than it should must not pass silently.
func TestTheCorpusLoadsEveryScenarioTheManifestLists(t *testing.T) {
	manifest, err := corpus.LoadManifest(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	sets, err := capture.LoadCorpusFeatures(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(sets) != len(manifest.Scenarios) {
		t.Errorf("loaded %d scenarios, manifest lists %d", len(sets), len(manifest.Scenarios))
	}
}

func writeManifest(t *testing.T, dir string, scenarios int) {
	t.Helper()
	var m corpus.Manifest
	m.SchemaVersion = "1"
	for i := 0; i < scenarios; i++ {
		m.Scenarios = append(m.Scenarios, corpus.Entry{ScenarioID: fmt.Sprintf("s%d", i)})
	}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func writeScenario(t *testing.T, dir, id string) {
	t.Helper()
	env := evidence.Envelope{}
	var buf bytes.Buffer
	if err := evidence.WriteNDJSON(&buf, []evidence.Envelope{env}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, id+".ndjson"), buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

// A scenario file that cannot be read must fail the load, not be skipped. A
// silently skipped file is a partial corpus, and a partial corpus produces
// differences that are artefacts of what is missing.
func TestABrokenScenarioFileIsRefused(t *testing.T) {
	dir := t.TempDir()
	writeManifest(t, dir, 2)
	writeScenario(t, dir, "s0")
	if err := os.WriteFile(filepath.Join(dir, "s1.ndjson"), []byte("{not json\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := capture.LoadCorpusFeatures(dir); err == nil {
		t.Fatal("a corpus with an unreadable scenario file loaded without error")
	} else if !strings.Contains(err.Error(), "s1.ndjson") {
		t.Errorf("the error does not name the file that failed: %v", err)
	}
}

// The manifest match is by identity, not by count. A count matches when one
// scenario has been renamed and another left behind, and that corpus loads clean
// while silently changing a published range: removing ben-17-purge-throttled and
// adding a stray file kept the count at 23 and moved modal_share's minimum from
// 0.111 to 0.167.
func TestACorpusWithTheRightCountButTheWrongScenariosIsRefused(t *testing.T) {
	dir := t.TempDir()
	writeManifest(t, dir, 2) // lists s0, s1
	writeScenario(t, dir, "s0")
	writeScenario(t, dir, "zz-leftover-from-a-rename") // count is 2, identity is not

	_, err := capture.LoadCorpusFeatures(dir)
	if err == nil {
		t.Fatal("a corpus with the right file count but the wrong scenarios loaded without error")
	}
	if !strings.Contains(err.Error(), "s1") || !strings.Contains(err.Error(), "zz-leftover-from-a-rename") {
		t.Errorf("the refusal names neither the missing nor the unlisted scenario: %v", err)
	}
}

// An extra scenario file that the manifest does not list is loaded into the
// comparison and shifts every range it participates in, while the manifest's own
// scenarios are all present. Nothing about the count reveals it.
func TestAnUnlistedScenarioFileIsRefused(t *testing.T) {
	dir := t.TempDir()
	writeManifest(t, dir, 1) // lists s0 only
	writeScenario(t, dir, "s0")
	writeScenario(t, dir, "zz-not-in-the-manifest")

	_, err := capture.LoadCorpusFeatures(dir)
	if err == nil {
		t.Fatal("a corpus containing a scenario its manifest does not list loaded without error")
	}
	if !strings.Contains(err.Error(), "zz-not-in-the-manifest") {
		t.Errorf("the refusal does not name the unlisted scenario: %v", err)
	}
}

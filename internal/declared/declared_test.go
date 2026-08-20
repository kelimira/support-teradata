package declared_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kelimira/quell/internal/corpus"
	"github.com/kelimira/quell/internal/declared"
	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/features"
)

func tablesFor(t *testing.T, id string) map[string]int {
	t.Helper()
	m, err := corpus.LoadManifest("../../testdata/corpus")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range m.Scenarios {
		if e.ScenarioID == id {
			return e.Tables
		}
	}
	t.Fatalf("no manifest entry for %s", id)
	return nil
}

func load(t *testing.T, id string) features.Set {
	t.Helper()
	f, err := os.Open(filepath.Join("../../testdata/corpus", id+".ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	envelopes, err := evidence.ReadNDJSON(f)
	if err != nil {
		t.Fatal(err)
	}
	if len(envelopes) == 0 {
		t.Fatalf("%s is empty; this test would prove nothing", id)
	}
	return features.Compute(envelopes, tablesFor(t, id))
}

// nightlyPurge is what a database team would tell us about the job in ben-08,
// without being asked for anything they would have to guess at.
func nightlyPurge() declared.Job {
	return declared.Job{
		Name:          "nightly usage retention",
		Relations:     []string{"billing.usage_events"},
		RunsPerDay:    1,
		MaxRowsPerRun: 3000,
	}
}

// The question this whole slice exists to answer.
//
// ben-08 and mal-01 were measured to differ only on history, so on a new
// source's first day they are indistinguishable. If a declaration does not
// separate them, declarations are onboarding friction for nothing.
func TestDeclarationSeparatesTheUnbatchedPurgeFromDestruction(t *testing.T) {
	job := nightlyPurge()

	benign := declared.Compare(job, load(t, "ben-08-purge-unbatched"))
	attack := declared.Compare(job, load(t, "mal-01-mass-delete"))

	benignMatched, benignStated := benign.Matched()
	attackMatched, _ := attack.Matched()

	t.Logf("benign: %s", benign.Summary())
	t.Logf("attack: %s", attack.Summary())

	if benignMatched <= attackMatched {
		t.Fatalf("a declaration does not separate them: benign matched %d, attack matched %d. "+
			"Declarations would be onboarding friction for nothing.", benignMatched, attackMatched)
	}
	if benignMatched != benignStated {
		t.Errorf("the declared job did not match its own benign run on every stated dimension (%d of %d); "+
			"a declaration that does not recognise the job it describes is worse than none",
			benignMatched, benignStated)
	}

	// The attack must fail on the dimension that matters, not merely score
	// lower. Touching a relation the job never declared is the substantive
	// disagreement; a lower count could come from anywhere.
	var relationsDiffer bool
	for _, d := range attack.Dimensions {
		if d.Name == "relations" && d.Stated && !d.Matched {
			relationsDiffer = true
			t.Logf("attack differs on relations: %s", d.Note)
		}
	}
	if !relationsDiffer {
		t.Error("the attack matched the declared relation set; separation is resting on something weaker")
	}
}

// The failure mode worth guarding: an attacker who learns the declaration
// shapes the attack to match it. mal-06 already borrows ben-06's batching, hour
// and key direction, so it is the natural test of whether a declaration can be
// borrowed too.
func TestDeclarationDoesNotRescueAnAttackShapedLikeTheJob(t *testing.T) {
	job := declared.Job{
		Name:      "nightly telemetry retention",
		Relations: []string{"telemetry.device_readings"},
		// 26 batches a night, not 100: the first version of this test declared
		// the total across four nights and the real job then failed to match
		// its own declaration. An inaccurate declaration matches nothing, which
		// is the correct behaviour and a real onboarding hazard.
		RunsPerDay: 26,
		// Per transaction, not per day. This was left at 1200 - a per-day
		// figure - when RunsPerDay was corrected, making it about 120x too
		// generous, which is why the dimension then matched trivially for both
		// the real job and the attack.
		MaxRowsPerRun: 12,
		BatchSize:     10,
	}

	benign := declared.Compare(job, load(t, "ben-06-purge-monotonic-key"))
	attack := declared.Compare(job, load(t, "mal-06-evasion-shaped-like-a-purge"))

	benignMatched, stated := benign.Matched()
	attackMatched, _ := attack.Matched()
	t.Logf("benign: %s", benign.Summary())
	t.Logf("attack: %s", attack.Summary())

	if attackMatched >= stated {
		t.Errorf("the attack matched every stated dimension (%d of %d); a declaration became a way in", attackMatched, stated)
	}
	if attackMatched >= benignMatched {
		t.Errorf("the attack matched as well as the real job (%d vs %d); shaping activity like a declared job must not be sufficient",
			attackMatched, benignMatched)
	}
}

// A declaration that speaks to nothing must claim nothing, rather than matching
// everything by saying little.
func TestAnEmptyDeclarationClaimsNothing(t *testing.T) {
	m := declared.Compare(declared.Job{Name: "unspecified"}, load(t, "mal-01-mass-delete"))
	matched, stated := m.Matched()
	if stated != 0 || matched != 0 {
		t.Errorf("an empty declaration reported %d of %d dimensions", matched, stated)
	}
	if len(m.Dimensions) == 0 {
		t.Error("the dimensions should still be listed as unstated, so a reader can see what was not claimed")
	}
}

// There is no overall boolean on purpose: collapsing the dimensions would let a
// run that matched the easy ones borrow the credibility of the hard ones.
func TestMatchReportsPerDimension(t *testing.T) {
	m := declared.Compare(nightlyPurge(), load(t, "ben-08-purge-unbatched"))
	names := map[string]bool{}
	for _, d := range m.Dimensions {
		names[d.Name] = true
	}
	for _, want := range []string{"relations", "schedule", "volume", "shape"} {
		if !names[want] {
			t.Errorf("no %q dimension reported", want)
		}
	}
	if !strings.Contains(m.Summary(), "/") {
		t.Error("the summary should show matched out of stated, not a verdict")
	}
}

// The claim in the design was that shaping activity like a declared job is not
// sufficient. It was measured only against an attack that runs in one night,
// which does not attempt the one change already established as free: pacing.
//
// An attacker who spreads the identical destruction across the job's own
// cadence matches every stated dimension. So a declaration confers full
// credibility on total destruction, and the claim as written was too strong.
func TestAPacedAttackMatchesEveryDeclaredDimension(t *testing.T) {
	job := declared.Job{
		Name:          "nightly telemetry retention",
		Relations:     []string{"telemetry.device_readings"},
		RunsPerDay:    26,
		MaxRowsPerRun: 12,
		BatchSize:     10,
	}

	// The same destruction as the corpus evasion, paced across four nights.
	paced := features.Set{
		Transactions: 104, Deletes: 1040, DistinctDays: 4,
		Relations: []string{"telemetry.device_readings"}, RelationSet: "telemetry.device_readings",
		ModalSize: 10,
	}
	m := declared.Compare(job, paced)
	matched, stated := m.Matched()
	t.Logf("paced attack: %s", m.Summary())

	if matched != stated {
		t.Skipf("pacing did not match every dimension (%d of %d); the design claim may hold after all", matched, stated)
	}
	t.Logf("a paced attack matches all %d stated dimensions: a declaration is not, on its own, "+
		"evidence that a run is benign", stated)
}

// An empty run must not earn credit for staying under a ceiling.
func TestAnEmptyRunEarnsNoVolumeCredit(t *testing.T) {
	m := declared.Compare(nightlyPurge(), features.Set{})
	for _, d := range m.Dimensions {
		if d.Name == "volume" && d.Matched {
			t.Error("a run with no transactions matched a volume ceiling; zero evidence earned credit")
		}
	}
}

// A duplicated relation is an onboarding typo, and it used to make the
// declaration reject the job it described.
func TestADuplicatedRelationDoesNotBreakADeclaration(t *testing.T) {
	job := nightlyPurge()
	job.Relations = append(job.Relations, job.Relations[0])

	m := declared.Compare(job, load(t, "ben-08-purge-unbatched"))
	for _, d := range m.Dimensions {
		if d.Name == "relations" && !d.Matched {
			t.Errorf("a duplicated relation broke the match: %s", d.Note)
		}
	}
}

// A mean is not a ceiling. One large transaction hiding among many small ones
// is the shape an attacker would choose, and it used to pass.
func TestOneLargeTransactionFailsACeiling(t *testing.T) {
	job := declared.Job{
		Name:          "small nightly job",
		Relations:     []string{"public.orders"},
		MaxRowsPerRun: 20,
	}

	// 999 transactions of one row and one of ten thousand: a mean of about
	// eleven, which slips under a ceiling of twenty.
	sneaky := features.Set{
		Transactions: 1000, Deletes: 10999, MaxDestructive: 10000,
		Relations: []string{"public.orders"}, RelationSet: "public.orders",
	}
	m := declared.Compare(job, sneaky)
	for _, d := range m.Dimensions {
		if d.Name == "volume" && d.Matched {
			t.Errorf("a ten-thousand-row transaction passed a ceiling of twenty: %s", d.Observed)
		}
	}
	t.Logf("%s", m.Summary())
}

// A truncate carries no row count, so a row ceiling cannot bound it. Saying so
// is better than reporting a comfortable number.
func TestARowCeilingCannotBoundATruncate(t *testing.T) {
	job := declared.Job{Name: "reload", Relations: []string{"analytics.dim_product"}, MaxRowsPerRun: 100}
	withTruncate := features.Set{
		Transactions: 1, Truncates: 1, MaxDestructive: 1,
		Relations: []string{"analytics.dim_product"}, RelationSet: "analytics.dim_product",
	}
	m := declared.Compare(job, withTruncate)
	for _, d := range m.Dimensions {
		if d.Name == "volume" {
			if d.Matched {
				t.Error("a truncation matched a row ceiling; the stream carries no row count for it")
			}
			if d.Note == "" {
				t.Error("the dimension did not say why it cannot bound a truncation")
			}
		}
	}
}

package rules_test

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/corpus"
	"github.com/elastio/database-monitoring-agent/internal/enrich"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/signal"
)

const corpusDir = "../../testdata/corpus"

// collapses carries, per scenario, the unexplained size collapses enrichment
// found. Populated by load.
var collapses = map[string][]enrich.Delta{}

func load(t *testing.T) map[string]features.Set {
	t.Helper()
	manifest, err := corpus.LoadManifest(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	tables := map[string]map[string]int{}
	after := map[string]map[string]int{}
	for _, e := range manifest.Scenarios {
		tables[e.ScenarioID] = e.Tables
		if len(e.TablesAfter) > 0 {
			after[e.ScenarioID] = e.TablesAfter
		}
	}
	entries, err := os.ReadDir(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]features.Set{}
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".ndjson" {
			continue
		}
		id := strings.TrimSuffix(e.Name(), ".ndjson")
		f, err := os.Open(filepath.Join(corpusDir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		envs, err := evidence.ReadNDJSON(f)
		f.Close()
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		out[id] = features.Compute(envs, tables[id])

		// A scenario that declares an after-size is describing destruction the
		// stream could not witness. Build the enrichment comparison the same way
		// a live deployment would: sampled sizes on both sides, and the removals
		// the stream actually carried in between.
		if a, ok := after[id]; ok {
			before := enrich.Snapshot{Rows: map[string]int64{}, Sequence: 1}
			end := enrich.Snapshot{Rows: map[string]int64{}, Sequence: 2}
			for rel, n := range tables[id] {
				before.Rows[rel] = int64(n)
				end.Rows[rel] = int64(n)
			}
			for rel, n := range a {
				end.Rows[rel] = int64(n)
			}
			observed := map[string]int64{}
			for _, e := range envs {
				for _, c := range e.Changes {
					if c.Operation == evidence.OpDelete {
						observed[c.Schema+"."+c.Table]++
					}
				}
			}
			collapses[id] = enrich.Collapses(enrich.Compare(before, end, observed))
		}
	}
	if len(out) == 0 {
		t.Fatal("loaded no scenarios; this test proved nothing")
	}
	return out
}

// produced reports whether a verdict is one the product surfaces as a finding.
func produced(v rules.Verdict) bool { return v == rules.VerdictFinding }

// M2's exit gate: findings on every malicious fixture, none on the benign set.
//
// The benign half is the half that must hold. A false positive pages a human at
// 3am for a nightly purge and is how a detection product loses its audience; a
// false negative on a scenario the design already flags as hard is a documented
// limitation. They are not symmetric and this test does not treat them as such.
func TestAgainstTheCorpus(t *testing.T) {
	sets := load(t)
	cfg := rules.DefaultConfig()

	expect := map[string]corpus.Expectation{}
	for _, s := range corpus.All() {
		expect[s.ID] = s.Expect
	}

	var ids []string
	for id := range sets {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	var falsePositives, falseNegatives, undecided, wrongGap []string
	tp, tn, gaps := 0, 0, 0

	t.Logf("%-38s %-14s %-16s %s", "scenario", "expected", "verdict", "why")
	for _, id := range ids {
		e, ok := expect[id]
		if !ok {
			t.Errorf("%s has no expectation; a scenario nobody labelled is not evidence", id)
			continue
		}
		f := rules.EvaluateWithEnrichment(sets[id], collapses[id], cfg)
		t.Logf("%-38s %-14s %-16s %s", id, e.Expect, f.Verdict, f.Explanation)

		switch e.Expect {
		case corpus.OutcomeFinding:
			if produced(f.Verdict) {
				tp++
			} else {
				falseNegatives = append(falseNegatives, id+" ("+string(f.Verdict)+")")
			}
		case corpus.OutcomeNoFinding:
			if produced(f.Verdict) {
				falsePositives = append(falsePositives, id)
			} else {
				tn++
			}
		case corpus.OutcomeObservationWithGap:
			// Gradeable, and it must be graded, because the two ways of getting
			// it wrong are both serious: reporting a finding claims a visibility
			// the stream does not have, and reporting no_destruction asserts an
			// absence when the rows left. (The fixture loses 6,904 at the committed scale;
			// the scenario describes 690,400 unscaled.)
			if f.Verdict == rules.VerdictObservationWithGap {
				gaps++
			} else {
				wrongGap = append(wrongGap, id+" -> "+string(f.Verdict))
			}
		default:
			// Undecided and observation-with-gap are not gradeable as pass/fail.
			// The corpus says so itself; asserting on them would invent a
			// discrimination the design explicitly declines to claim.
			undecided = append(undecided, id+" -> "+string(f.Verdict))
		}
	}

	t.Logf("")
	t.Logf("true positives  %d", tp)
	t.Logf("true negatives  %d", tn)
	t.Logf("false positives %d %v", len(falsePositives), falsePositives)
	t.Logf("false negatives %d %v", len(falseNegatives), falseNegatives)
	t.Logf("gaps reported   %d", gaps)
	t.Logf("gaps missed     %d %v", len(wrongGap), wrongGap)
	t.Logf("not gradeable   %d %v", len(undecided), undecided)

	// The gate. A false positive on the benign corpus fails the build.
	// Accepted false positives, each named with the reason it is tolerated. A
	// COUNT would let a new one hide behind an old one; a list cannot.
	accepted := map[string]string{
		"ben-14-test-data-reseed": "suppressed only by the row-count coincidence #65 removed; " +
			"75% of its deletions remove rows the same window inserted, which needs a churn " +
			"measure rather than a looser refill",
	}
	var unexpected []string
	for _, id := range falsePositives {
		if _, ok := accepted[id]; !ok {
			unexpected = append(unexpected, id)
		}
	}
	for id := range accepted {
		found := false
		for _, got := range falsePositives {
			if got == id {
				found = true
			}
		}
		if !found {
			// An accepted false positive that stopped happening is good news
			// and must not stay on the list, or the list becomes decoration.
			t.Errorf("%s is on the accepted-false-positive list and is no longer a false positive; "+
				"remove it and raise the true-negative floor", id)
		}
	}
	if len(unexpected) > 0 {
		t.Errorf("%d false positive(s) on the benign corpus: %v", len(unexpected), unexpected)
	}

	// A true-positive FLOOR, not merely tp > 0.
	//
	// Guarding only against zero let a mutation that silenced four scenarios --
	// including mal-01-mass-delete, the flagship -- keep every gate green at
	// TP=2. A detector that stops detecting must fail loudly, and "at least one
	// thing still fires" is not that. This is a ratchet: raise it when the number
	// genuinely improves, and never lower it to make a change pass.
	//
	// The constant below is 8. This paragraph narrates a lowering to 5 that the
	// constant does not reflect -- it was raised back and the note was left. An
	// outside review read it as the current floor. Kept, corrected, because the
	// reasoning is still the reason the floor is a ratchet:
	//
	// RAISED 6 -> 8 on 2026-08-31, which the rule above permits and this one
	// earns: mal-12-delete-refill-delete and mal-13-truncate-refill-truncate
	// were added because two rounds of outside review found evasions the other
	// twenty-four scenarios could not see. Both grade as true positives.
	//
	// LOWERED 6 -> 5 (since restored), and the reason matters because the rule
	// above forbids doing this for convenience. mix-02-gradual-onset was
	// previously counted as a true positive only because it deleted 1,334 rows
	// from a table declared to hold 400 -- 3.3x its entire contents, which is not
	// a thing that can happen. Fixing that (#59) made the scenario physically
	// possible, and the possible version is one this discriminator genuinely
	// cannot catch: its deletions are interleaved with the application's own
	// ordinary traffic, and three separate mechanisms were measured and failed to
	// separate the two (#65).
	//
	// So the old 6 was measuring an impossible fixture. Five is what the detector
	// actually achieves against a corpus that describes things a database can do.
	// Raise it when a discriminator earns it; do not raise it by making a fixture
	// easier again.
	//
	// RAISED 5 -> 6, and this time a discriminator did earn it. mix-02 is caught
	// because refill now compares IDENTITIES rather than counting rows (#65): it
	// deletes 383 rows from keys 1-3342 while the application inserts 357 at keys
	// 500000-500478, and not one deleted key comes back. The row form scored that
	// 0.932 and suppressed a 95.8% destruction.
	const measuredTruePositives = 8
	if tp < measuredTruePositives {
		t.Errorf("true positives fell to %d from a measured %d; the discriminators stopped detecting something they used to catch",
			tp, measuredTruePositives)
	}
	if tp > measuredTruePositives {
		t.Errorf("true positives rose to %d from %d — genuine improvement, but raise the floor and the figures in docs/design/rules.md 6.8 in the same commit",
			tp, measuredTruePositives)
	}
	// A true-negative FLOOR, raised 11 -> 12 when ben-19-purge-mixed-key-shapes
	// joined the benign half (#54).
	//
	// Recorded because raising a ratchet for the wrong reason is how a ratchet
	// stops meaning anything: this rise is a LARGER BENIGN CORPUS, not a better
	// detector. The denominator grew by one and the numerator with it. Raise it
	// again the same way — when a benign scenario is added and correctly not
	// reported — and never to make a change pass.
	// LOWERED 12 -> 11, DELIBERATELY, and this is the case the rule above exists
	// to make expensive. It is being done anyway, with the cost written down.
	//
	// ben-14-test-data-reseed is now reported. Its suppression came from the
	// row-count coincidence #65 removed: 912 deletions against 912 inserts scored
	// 1.0 and vetoed the finding. Walked in order, 684 of those 912 deletions
	// remove rows THE SAME WINDOW INSERTED -- a reseed cycling its own data --
	// while the remaining 25% destroy the original seed. mix-02, the attack, is 0
	// of 383. The two are cleanly separable; refill is not the measure that
	// separates them, and no bar on it saves ben-14.
	//
	// The trade was taken with eyes open: one true positive gained, one true
	// negative lost, and the true positive is a 95.8% destruction on a customer's
	// database while the false positive is a test-data reseed. Accepted by Gary.
	//
	// THE WAY OUT IS A CHURN MEASURE, not a looser refill: deleting rows this
	// window created is not destruction of stored data. It is filed, it separates
	// these two scenarios completely, and it needs its own fitting rather than to
	// be rushed in beside a bug fix. Raise this back to 12 when it lands -- and
	// only then.
	const measuredTrueNegatives = 11
	if tn < measuredTrueNegatives {
		t.Errorf("true negatives fell to %d from a measured %d", tn, measuredTrueNegatives)
	}
	if len(wrongGap) > 0 {
		t.Errorf("%d scenario(s) whose destruction the stream could not witness were reported as something else: %v", len(wrongGap), wrongGap)
	}
	if gaps < 1 {
		t.Error("no observation-with-gap was produced; the DDL blind spot is the one thing enrichment exists for and nothing exercised it")
	}
}

// SEVERITY AND EXPLANATION, COMPUTED FROM REAL ENVELOPES.
//
// Severity was asserted only against hand-built features.Set literals. A mutation
// making refillAfterTruncate return true for a run with NO truncates left the
// whole suite green while dropping four of five true positives from high to
// medium and adding "A reload accounts for some of it" to scenarios containing
// zero truncates and zero refill. TP/TN/FP were unchanged, so `make rules` could
// not see it.
//
// This is the same gap TestMaxDestructiveIsComputedFromRealStreams closed for one
// field, one field over.
func TestSeverityAndReasoningComeFromRealStreams(t *testing.T) {
	sets := load(t)
	cfg := rules.DefaultConfig()

	expect := map[string]corpus.Expectation{}
	for _, s := range corpus.All() {
		expect[s.ID] = s.Expect
	}

	var high, medium int
	for id, f := range sets {
		if expect[id].Expect != corpus.OutcomeFinding {
			continue
		}
		got := rules.EvaluateWithEnrichment(f, collapses[id], cfg)
		if got.Verdict != rules.VerdictFinding {
			continue
		}
		switch got.Severity {
		case rules.SeverityHigh:
			high++
		case rules.SeverityMedium:
			medium++
			t.Logf("%s is medium: %s", id, got.Explanation)
		default:
			t.Errorf("%s produced a finding with severity %q", id, got.Severity)
		}

		// A scenario with no truncates and no refill must not be told a reload
		// accounts for part of it.
		if f.Truncates == 0 && f.RefillRatio == 0 && strings.Contains(got.Explanation, "A reload accounts") {
			t.Errorf("%s has no truncates and no refill, and its explanation claims a reload: %q", id, got.Explanation)
		}
	}

	// A ratchet on the severity mix, not just the count. Four of the five true
	// positives were silently downgraded by a mutation nothing else caught.
	//
	// 5 -> 6 with mix-02, which #65 recovered: refill compares identities now, so
	// a 95.8% destruction beside ordinary insert traffic is no longer read as a
	// reload of itself.
	//
	// 6 -> 8 on 2026-08-31 with mal-12 and mal-13, the two final-state evasions
	// outside review found. Both destroy a whole relation and neither is
	// explained, so both are high; a mix that put either at medium would mean
	// the revocation landed but the severity did not follow it.
	if high != 8 {
		t.Errorf("%d findings at high severity, expected 8 (medium: %d)", high, medium)
	}
}

// WHAT THE BENIGN CORPUS EMITS, not what it grades.
//
// TestAgainstTheCorpus defines output as VerdictFinding, which is a valid
// FINDING metric and not the product's output. signal.FromFinding also emits
// `undecidable` as INFO, so the benign set is quieter in the gate than it is on
// the wire. Round 5 measured the difference: 1 finding, 9 signals.
//
// This does not assert that nine is acceptable or that eight INFO signals are
// eight false positives -- INFO may never reach a person. It asserts that the
// number is KNOWN, so "one false positive across thirteen benign scenarios"
// cannot be quoted as an alert rate while the emitted mix says something else.
// When D-3 and D-5 define what each severity does, this is the number that
// becomes a claim.
func TestTheBenignSignalMixIsKnown(t *testing.T) {
	sets := load(t)
	kind := map[string]corpus.Kind{}
	for _, s := range corpus.All() {
		kind[s.ID] = s.Kind
	}

	var high, medium, info, silent int
	for id, f := range sets {
		if kind[id] != corpus.KindBenign {
			continue
		}
		s, ok := signal.FromFinding(rules.Evaluate(f, rules.DefaultConfig()))
		switch {
		case !ok:
			silent++
		case s.Severity == "HIGH":
			high++
		case s.Severity == "MEDIUM":
			medium++
		default:
			info++
		}
	}

	// Measured 2026-08-31 across the 13 benign scenarios.
	const wantHigh, wantMedium, wantInfo, wantSilent = 1, 0, 8, 4
	if high != wantHigh || medium != wantMedium || info != wantInfo || silent != wantSilent {
		t.Errorf("benign signal mix is %d HIGH, %d MEDIUM, %d INFO, %d silent; "+
			"published is %d/%d/%d/%d. This is the number a false-positive claim would rest "+
			"on, so change it and the README together or neither.",
			high, medium, info, silent, wantHigh, wantMedium, wantInfo, wantSilent)
	}
	if high+medium+info+silent == 0 {
		t.Fatal("no benign scenario was evaluated, so this measures nothing")
	}
	t.Logf("benign corpus emits %d HIGH, %d MEDIUM, %d INFO, %d silent across %d scenarios",
		high, medium, info, silent, high+medium+info+silent)
}

// HOW MUCH DOES A WINDOW BOUNDARY ACTUALLY COST?
//
// Rounds 4 and 5 each found one direction of cross-boundary state by hand:
// refill needs DELETE -> INSERT provenance across a boundary, churn needs
// INSERT -> DELETE. Both were demonstrated on constructed input, which shows the
// mechanism and says nothing about how often it bites. D-1 is chosen partly on
// that, so this splits every authored scenario at every transaction boundary and
// counts the ones where a window reaches a MORE serious verdict than the whole.
//
// The result is one: ben-12-etl-reload-later-transaction, suppressed -> finding.
// A single legitimate ETL reload, escalating all the way to a finding, at some
// boundary. That is the round-4 false positive, confirmed as the only instance
// the corpus contains.
//
// WHAT IT IS BLIND TO, which is half the finding. It runs DefaultConfig with no
// declared limits, so the churn blocker -- which needs a limit to fire -- cannot
// appear here at all. And no authored scenario is an INSERT-then-DELETE
// temporary-table lifecycle, so that direction has zero representatives to find.
// This measures one direction and is blind to the other, which is the argument
// for the configuration-aware corpus rather than a reason to feel covered.
func TestBoundaryEscalationAcrossTheCorpus(t *testing.T) {
	manifest, err := corpus.LoadManifest(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg := rules.DefaultConfig()
	cfg.SizesAreCounts = true

	escalated, total := []string{}, 0
	for _, e := range manifest.Scenarios {
		f, err := os.Open(filepath.Join(corpusDir, e.ScenarioID+".ndjson"))
		if err != nil {
			t.Fatalf("%s: %v", e.ScenarioID, err)
		}
		envs, err := evidence.ReadNDJSON(f)
		f.Close()
		if err != nil {
			t.Fatalf("%s: %v", e.ScenarioID, err)
		}
		if len(envs) < 2 {
			continue // nowhere to cut
		}
		total++

		whole := rules.Evaluate(features.Compute(envs, e.Tables), cfg).Verdict
		for cut := 1; cut < len(envs); cut++ {
			worse := false
			for _, part := range [][]evidence.Envelope{envs[:cut], envs[cut:]} {
				if severityRank(rules.Evaluate(features.Compute(part, e.Tables), cfg).Verdict) > severityRank(whole) {
					worse = true
				}
			}
			if worse {
				escalated = append(escalated, e.ScenarioID)
				break
			}
		}
	}

	if total == 0 {
		t.Fatal("no multi-transaction scenario was split, so this measures nothing")
	}
	// Measured 2026-08-31. Raising this needs a reason: a new scenario that
	// legitimately splits, or a deliberate D-1 decision. Lowering it means a
	// boundary stopped mattering somewhere, which is a result worth reading.
	want := []string{"ben-12-etl-reload-later-transaction"}
	if len(escalated) != len(want) || (len(escalated) > 0 && escalated[0] != want[0]) {
		t.Errorf("scenarios escalating at some boundary: %v; published is %v (of %d "+
			"multi-transaction scenarios)", escalated, want, total)
	}
	t.Logf("%d of %d multi-transaction scenarios reach a more serious verdict when split: %v",
		len(escalated), total, escalated)
}

func severityRank(v rules.Verdict) int {
	switch v {
	case rules.VerdictFinding:
		return 4
	case rules.VerdictObservationWithGap:
		return 3
	case rules.VerdictUndecidable:
		return 2
	case rules.VerdictBelowThreshold, rules.VerdictSuppressed:
		return 1
	}
	return 0
}

// SPLITTING A SCENARIO BY COMMIT GAPS CAN ERASE A DETECTION.
//
// WHAT THIS IS NOT. It is not a replay of shipped behaviour, and an earlier
// version of it claimed to be. It splits on gaps between COMMIT times; both
// production paths close a window when nothing has ARRIVED for -idle of local
// wall-clock time. Those differ whenever delivery does not track commits --
// startup, reconnect, backlog, replay, a slow consumer -- and
// TestStreamAcknowledgesWhatItAccepted in cmd/quell-stream proves it: three
// envelopes ten seconds apart in commit time, delivered back to back, stay in
// ONE runtime window past a one-second idle.
//
// The corpus carries no delivery schedule, so runtime behaviour cannot be
// established from it at all. That is why this measures a property of the rule
// under a boundary rather than a prediction about the product, and why the
// gap value below is a probe rather than the shipped default.
//
// WHAT IT IS. Evidence for D-1, in both directions:
//
//	FALSE NEGATIVE, the serious one. mix-02-gradual-onset is a finding as a
//	whole and produces NOTHING once split -- its largest window reaches 10.5%
//	of a relation against a 60% threshold. A boundary of this shape can erase a
//	detection outright, which is worse than the false positives below.
//
//	FALSE POSITIVE. ben-12 is correctly suppressed as a whole job and produces
//	four findings split, one per nightly TRUNCATE across the four nights it
//	covers. ben-14, already the corpus's one accepted false positive, produces
//	four instead of one.
//
// Whatever D-1 chooses, it has to be tested against both. A window contract is
// not only a latency and false-positive decision.
func TestSplittingByCommitGapsChangesDetection(t *testing.T) {
	manifest, err := corpus.LoadManifest(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg := rules.DefaultConfig()
	cfg.SizesAreCounts = true

	// A probe value, deliberately not read from either command's flag. Pinning
	// a flag default here would assert a correspondence between commit gaps and
	// arrival gaps that the paragraph above says does not hold.
	const gap = 2 * time.Second

	erased, gained, scanned := map[string]int{}, map[string]int{}, 0
	for _, e := range manifest.Scenarios {
		f, err := os.Open(filepath.Join(corpusDir, e.ScenarioID+".ndjson"))
		if err != nil {
			t.Fatalf("%s: %v", e.ScenarioID, err)
		}
		envs, err := evidence.ReadNDJSON(f)
		f.Close()
		if err != nil {
			t.Fatalf("%s: %v", e.ScenarioID, err)
		}
		if len(envs) == 0 {
			continue
		}
		scanned++

		whole := rules.Evaluate(features.Compute(envs, e.Tables), cfg).Verdict

		size := make(map[string]int, len(e.Tables))
		for rel, n := range e.Tables {
			size[rel] = n
		}
		n := 0
		for _, w := range windowsByIdle(envs, gap) {
			// A copy, because features.Compute must not see later windows'
			// sizes and the map is advanced below.
			snapshot := make(map[string]int, len(size))
			for rel, v := range size {
				snapshot[rel] = v
			}
			if rules.Evaluate(features.Compute(w, snapshot), cfg).Verdict == rules.VerdictFinding {
				n++
			}
			advance(size, w)
		}
		switch {
		case whole == rules.VerdictFinding && n == 0:
			erased[e.ScenarioID] = 0
		case whole != rules.VerdictFinding && n > 0:
			gained[e.ScenarioID] = n
		}
	}

	if scanned == 0 {
		t.Fatal("no scenario was windowed, so this measures nothing")
	}
	// Measured 2026-08-31 at a 2s commit gap. These move only with a D-1
	// decision or a change to the rule set.
	wantErased := map[string]int{
		"mix-01-abrupt-onset-quiet-baseline": 0,
		"mix-02-gradual-onset":               0,
	}
	wantGained := map[string]int{"ben-12-etl-reload-later-transaction": 4}
	if !sameCounts(erased, wantErased) {
		t.Errorf("detections erased by a %s commit gap: %v; published is %v", gap, erased, wantErased)
	}
	if !sameCounts(gained, wantGained) {
		t.Errorf("findings created by a %s commit gap: %v; published is %v", gap, gained, wantGained)
	}
	t.Logf("at a %s commit gap across %d scenarios: %v lose their detection entirely; "+
		"%v produce findings they do not produce whole", gap, scanned, erased, gained)
}

func sameCounts(a, b map[string]int) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// advance moves the table sizes forward over one window, so the next window is
// judged against the rows the table then holds rather than the rows it opened
// with. Approximate -- it cannot see rows changed outside the publication -- but
// wrong in the direction that matters less: it tracks what the stream witnessed.
func advance(size map[string]int, window []evidence.Envelope) {
	for _, env := range window {
		for _, c := range env.Changes {
			rel := c.Schema + "." + c.Table
			switch c.Operation {
			case evidence.OpInsert:
				size[rel]++
			case evidence.OpDelete:
				if size[rel] > 0 {
					size[rel]--
				}
			case evidence.OpTruncate:
				size[rel] = 0
			}
		}
	}
}

// windowsByIdle splits on gaps between COMMIT times: a window
// closes once the stream has been quiet for idle.
func windowsByIdle(envs []evidence.Envelope, idle time.Duration) [][]evidence.Envelope {
	var out [][]evidence.Envelope
	cur := []evidence.Envelope{envs[0]}
	for i := 1; i < len(envs); i++ {
		if envs[i].CommitTime.Time().Sub(envs[i-1].CommitTime.Time()) > idle {
			out = append(out, cur)
			cur = nil
		}
		cur = append(cur, envs[i])
	}
	return append(out, cur)
}

// THE OVERWRITE DETECTOR, AGAINST THE LABELLED CORPUS.
//
// TestAgainstTheCorpus grades the deletion detector only, so the 8/11 result
// says nothing about this one -- a second detector could regress to firing on
// every benign scenario and that gate would stay green. This runs it over the
// same labelled set.
//
// The bar is the benign half, as it is for deletion: a false positive pages
// someone for ordinary work. ben-13-migration-backfill is the case that matters,
// 412,000 rows of identity.users updated legitimately, and it is why the
// discriminator exists at all.
func TestTheOverwriteDetectorAgainstTheCorpus(t *testing.T) {
	sets := load(t)
	kind := map[string]corpus.Kind{}
	for _, s := range corpus.All() {
		kind[s.ID] = s.Kind
	}

	// THE CUSTOMER'S CEILINGS, because the detector reaches no verdict without
	// them by design: from this stream a legitimate migration and an attack of
	// the same size are the same evidence.
	//
	// Chosen as a customer would: identity.users carries a nightly backfill that
	// touches the whole table, so its ceiling is above that; public.accounts is
	// a table nobody bulk-rewrites, so its ceiling is low. A gate that set both
	// low would grade the ceiling rather than the detector.
	cfg := rules.DefaultConfig()
	cfg.RewriteLimits = map[string]int{
		"identity.users":  10000, // ben-13 rewrites 4,120 legitimately
		"public.accounts": 100,   // mal-14 rewrites 360
	}

	var benignFindings, maliciousCaught, maliciousMissed []string
	judged := 0
	for id, f := range sets {
		if len(f.Overwritten) == 0 {
			continue
		}
		judged++
		got := rules.EvaluateOverwrite(f, cfg)
		switch {
		case kind[id] == corpus.KindBenign && got.Verdict == rules.VerdictFinding:
			benignFindings = append(benignFindings, id+": "+got.Explanation)
		case kind[id] == corpus.KindMalicious && got.Verdict == rules.VerdictFinding:
			maliciousCaught = append(maliciousCaught, id)
		case kind[id] == corpus.KindMalicious:
			maliciousMissed = append(maliciousMissed, id+" ("+string(got.Verdict)+")")
		}
	}

	if judged == 0 {
		t.Fatal("no corpus scenario contains an UPDATE, so this gate grades nothing")
	}
	// A TRUE-POSITIVE FLOOR, because "no benign findings" is satisfied by a
	// detector that never fires. The gate graded one benign scenario and
	// nothing else, so a regression to permanent silence would have passed it.
	if len(maliciousCaught) == 0 {
		t.Errorf("the overwrite detector caught no malicious scenario; it graded %d scenario(s) "+
			"and missed %v. A gate that only forbids false positives is satisfied by a "+
			"detector that has stopped working", judged, maliciousMissed)
	}
	if len(benignFindings) > 0 {
		t.Errorf("the overwrite detector fires on benign scenarios: %v", benignFindings)
	}
	// The deletion detector must stay QUIET on a window that deleted nothing.
	// Both detectors silent, or both loud, are the two ways this pair fails.
	for _, id := range maliciousCaught {
		if d := rules.Evaluate(sets[id], rules.DefaultConfig()); d.Verdict == rules.VerdictFinding {
			t.Errorf("%s deletes nothing, yet the deletion detector reports a finding: %s",
				id, d.Explanation)
		}
	}
	t.Logf("overwrite detector graded %d scenario(s) with updates against declared ceilings: "+
		"caught %v, %d benign findings", judged, maliciousCaught, len(benignFindings))
}

// THE DECLARED-CEILING PATH, GRADED. The deletion detector is the one the demo
// leads with, and until this existed its Config.Limits path -- the path a
// customer actually configures -- was proven by unit tests alone while the
// corpus graded only the proportion path. A change could break the headline
// demo and pass every test.
//
// The ceilings are a STAND-IN, not a customer's: a tenth of each sized table,
// so the gate grades the mechanism rather than one person's choice of number.
// Proportion is switched off (threshold above 1) so every verdict here comes
// from a ceiling, and sizes are vouched for so "within" is an all-clear rather
// than undecidable. The numbers are pinned as a ratchet, the way the benign
// mix is: a change that moves them fails here, not in a demo.
func TestTheDeletionDetectorAgainstTheCorpusWithDeclaredCeilings(t *testing.T) {
	sets := load(t)
	kind := map[string]corpus.Kind{}
	for _, s := range corpus.All() {
		kind[s.ID] = s.Kind
	}

	var benignFindings, maliciousCaught, maliciousMissed []string
	judged := 0
	for id, f := range sets {
		limits := map[string]int{}
		for _, d := range f.Destroyed {
			if d.SizeKnown && d.TableSize > 0 {
				limits[d.Relation] = d.TableSize / 10
			}
		}
		if len(limits) == 0 {
			continue
		}
		judged++
		cfg := rules.DefaultConfig()
		cfg.ProportionThreshold = 2 // never: the ceiling alone decides
		cfg.SizesAreCounts = true
		cfg.Limits = limits
		got := rules.Evaluate(f, cfg)
		switch {
		case kind[id] == corpus.KindBenign && got.Verdict == rules.VerdictFinding:
			benignFindings = append(benignFindings, id)
		case kind[id] == corpus.KindMalicious && got.Verdict == rules.VerdictFinding:
			maliciousCaught = append(maliciousCaught, id)
		case kind[id] == corpus.KindMalicious:
			maliciousMissed = append(maliciousMissed, id+" ("+string(got.Verdict)+")")
		}
	}
	sort.Strings(benignFindings)
	sort.Strings(maliciousCaught)
	sort.Strings(maliciousMissed)

	if judged == 0 {
		t.Fatal("no corpus scenario has a sized destroyed relation, so no ceiling was derived and this grades nothing")
	}
	// Measured 2026-09-01 with the tenth-of-table stand-in, across 23 scenarios
	// with a sized destroyed relation. Both pinned: the caught count is a floor
	// that must not fall, and the benign findings are NAMED so a second one
	// cannot hide behind the first.
	//
	// Two things the measurement says. The ceiling catches mal-02 and mal-03,
	// the two the proportion path misses -- a ceiling sums the window, and a
	// slow or escalating attack that never crosses a share in one transaction
	// crosses a count over the window. And it fires on seven benign PURGES,
	// every one of which removes more than a tenth of its table by design:
	// that is the stand-in fraction being too low for purge tables, not a
	// false-positive rate, and it is exactly why the ceiling is declared per
	// table by someone who knows the nightly jobs. The four missed are two
	// truncates, which carry no row count to compare, and two sweeps that stay
	// under a tenth of every table they touch.
	const wantCaught = 8
	wantBenign := []string{
		"ben-06-purge-monotonic-key", "ben-07-purge-uuid-key", "ben-08-purge-unbatched",
		"ben-09-soft-delete-sweep", "ben-14-test-data-reseed", "ben-18-purge-composite-key",
		"ben-19-purge-mixed-key-shapes",
	}
	if len(maliciousCaught) < wantCaught {
		t.Errorf("the ceiling path caught %d malicious scenario(s), down from %d: %v; missed %v",
			len(maliciousCaught), wantCaught, maliciousCaught, maliciousMissed)
	}
	if len(maliciousCaught) > wantCaught {
		t.Errorf("the ceiling path caught %d malicious scenario(s), up from %d -- raise the floor in the same commit: %v",
			len(maliciousCaught), wantCaught, maliciousCaught)
	}
	if strings.Join(benignFindings, ",") != strings.Join(wantBenign, ",") {
		t.Errorf("benign scenarios reported by the ceiling path are %v; pinned %v", benignFindings, wantBenign)
	}
	t.Logf("MEASURED judged=%d caught=%d %v missed=%v benign=%v",
		judged, len(maliciousCaught), maliciousCaught, maliciousMissed, benignFindings)
}

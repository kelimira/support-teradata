// The second detector: rows rewritten in place.
//
// Encryption in place deletes nothing, so the deletion detector is blind to it
// by construction. The customer's declared ceiling is what decides here, for a
// reason worth stating: volume alone cannot separate a migration from an attack,
// and the column comparison that could needs an old row image PostgreSQL does
// not send by default.
package rules_test

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/signal"
)

func rewrote(rel string, rows, size int) features.Set {
	share := 0.0
	if size > 0 {
		share = float64(rows) / float64(size)
	}
	return features.Set{Overwritten: []features.RelationOverwrite{{
		Relation: rel, RowsRewritten: rows, CountExact: true,
		TableSize: size, SizeKnown: size > 0, Share: share,
	}}}
}

// The REWRITE ceiling, which is a different map from the deletion one on
// purpose: a table can tolerate routine archival deletes and no rewrites at all.
func ceiling(rel string, n int) rules.Config {
	c := rules.DefaultConfig()
	c.RewriteLimits = map[string]int{rel: n}
	return c
}

// THE CASE THE DETECTOR EXISTS FOR. Every row still present, contents replaced,
// and more rows touched than the customer said should ever be.
func TestARewriteBeyondTheDeclaredCeilingIsAFinding(t *testing.T) {
	f := rewrote("identity.users", 900, 1000)

	if d := rules.Evaluate(f, ceiling("identity.users", 500)); d.Verdict == rules.VerdictFinding {
		t.Errorf("the deletion detector reported a finding on a window that deleted nothing: %v", d.Verdict)
	}

	got := rules.EvaluateOverwrite(f, ceiling("identity.users", 500))
	if got.Verdict != rules.VerdictFinding {
		t.Fatalf("verdict is %q, expected a finding: 900 rows rewritten against a declared 500", got.Verdict)
	}
	if got.Severity != rules.SeverityHigh {
		t.Errorf("severity is %q, expected high", got.Severity)
	}
	for _, want := range []string{"900", "500", "nothing deleted"} {
		if !strings.Contains(got.Explanation, want) {
			t.Errorf("the explanation omits %q: %s", want, got.Explanation)
		}
	}
}

// Within the ceiling is ordinary work, whatever its volume.
func TestARewriteWithinTheCeilingIsNotAFinding(t *testing.T) {
	if got := rules.EvaluateOverwrite(rewrote("identity.users", 400, 1000),
		ceiling("identity.users", 500)); got.Verdict == rules.VerdictFinding {
		t.Errorf("verdict is a finding at 400 rows against a declared 500: %s", got.Explanation)
	}
}

// NO CEILING, NO VERDICT.
//
// ben-13-migration-backfill rewrites 412,000 rows of identity.users
// legitimately, and from this stream that is indistinguishable from an attacker
// rewriting 412,000 rows. Silence would hide the attack; a finding would page
// someone for every nightly job. Undecidable is the only honest answer, and it
// names what would settle it.
func TestNoDeclaredCeilingIsUndecidable(t *testing.T) {
	got := rules.EvaluateOverwrite(rewrote("identity.users", 412000, 500000), rules.DefaultConfig())
	if got.Verdict != rules.VerdictUndecidable {
		t.Fatalf("verdict is %q, expected undecidable with no declared limit", got.Verdict)
	}
	if !strings.Contains(got.Explanation, "limit") {
		t.Errorf("the explanation does not say what would settle it: %s", got.Explanation)
	}
	for _, c := range got.Checks {
		if c.Applied {
			t.Error("a check reports as applied when no limit was declared for it to apply")
		}
	}
}

// A hot row updated repeatedly is one row.
//
// Counting update EVENTS made one row updated nine hundred times into 90% of a
// thousand-row table and a HIGH finding -- on the most ordinary thing an OLTP
// database does.
func TestAHotRowIsOneRow(t *testing.T) {
	col := func(v string) *string { return &v }
	var chs []evidence.Change
	for i := 0; i < 900; i++ {
		chs = append(chs, evidence.Change{Seq: i, Operation: evidence.OpUpdate,
			Schema: "public", Table: "orders", Key: map[string]*string{"id": col("1")},
			New: map[string]*string{"id": col("1"), "a": col("x")}})
	}
	f := features.Compute([]evidence.Envelope{{Changes: chs}}, map[string]int{"public.orders": 1000})
	if len(f.Overwritten) != 1 {
		t.Fatalf("expected one relation, got %d", len(f.Overwritten))
	}
	if got := f.Overwritten[0].RowsRewritten; got != 1 {
		t.Errorf("one row updated 900 times reports %d rows rewritten", got)
	}
	if v := rules.EvaluateOverwrite(f, ceiling("public.orders", 500)).Verdict; v == rules.VerdictFinding {
		t.Errorf("a single hot row produced a finding against a ceiling of 500")
	}
}

// Two detectors judging one window are two findings, correlatable separately.
func TestTheSignalNamesWhichDetectorProducedIt(t *testing.T) {
	ow := rules.EvaluateOverwrite(rewrote("identity.users", 900, 1000),
		ceiling("identity.users", 500)).WithIdentity("src")
	del := rules.Evaluate(unsized(900), limits(500)).WithIdentity("src")

	os, ok := signal.FromFinding(ow)
	if !ok {
		t.Fatal("no signal from a high overwrite finding")
	}
	ds, ok := signal.FromFinding(del)
	if !ok {
		t.Fatal("no signal from the deletion finding")
	}
	if os.DetectorID != rules.DetectorBulkOverwrite || ds.DetectorID != rules.DetectorBulkDeletion {
		t.Errorf("detector ids are %q and %q", ds.DetectorID, os.DetectorID)
	}
	if ow.FindingID == del.FindingID {
		t.Error("the two detectors' findings share one id, so the platform cannot hold both")
	}
	if !strings.Contains(os.CorrelationKey, "identity.users") {
		t.Errorf("correlation key %q names no relation", os.CorrelationKey)
	}
	if os.Confidence != 1 {
		t.Errorf("confidence is %v on a finding the customer's own ceiling decided", os.Confidence)
	}
}

// Findings that print different evidence must not deduplicate as one.
func TestFindingsThatDifferDoNotShareAnID(t *testing.T) {
	byRows := func(rows int) string {
		return rules.EvaluateOverwrite(rewrote("identity.users", rows, 1000),
			ceiling("identity.users", 100)).WithIdentity("src").FindingID
	}
	if byRows(900) == byRows(800) {
		t.Error("900 and 800 rows rewritten share one finding id")
	}
	byLimit := func(lim int) string {
		return rules.EvaluateOverwrite(rewrote("identity.users", 900, 1000),
			ceiling("identity.users", lim)).WithIdentity("src").FindingID
	}
	if byLimit(100) == byLimit(500) {
		t.Error("findings printing a limit of 100 and of 500 share one id")
	}
}

// The reported span comes from the relations the finding is about.
func TestTheObservedSpanIgnoresUnrelatedRelations(t *testing.T) {
	col := func(v string) *string { return &v }
	at := func(ts string, schema, table string) evidence.Envelope {
		p, _ := time.Parse(time.RFC3339, ts)
		return evidence.Envelope{CommitTime: evidence.NewTimestamp(p),
			Changes: []evidence.Change{{Operation: evidence.OpUpdate, Schema: schema, Table: table,
				Key: map[string]*string{"id": col("1")}, New: map[string]*string{"id": col("1")}}}}
	}
	f := rules.EvaluateOverwrite(rewrote("public.accounts", 900, 1000),
		ceiling("public.accounts", 100)).
		WithObserved([]evidence.Envelope{
			at("2026-08-31T02:00:00Z", "other", "logs"),
			at("2026-08-31T02:30:00Z", "public", "accounts"),
		}).WithIdentity("src")

	if f.Observed == nil {
		t.Fatal("no observation at all")
	}
	if !strings.Contains(f.Observed.FirstDestructive.CommitTime, "02:30") {
		t.Errorf("the span starts at %s, from an update to a relation this finding is not "+
			"about; expected 02:30", f.Observed.FirstDestructive.CommitTime)
	}
}

// A ROW WE CANNOT NAME IS NOT A ROW.
//
// Distinct-identity counting fixed the hot row on a keyed table and left it
// intact on one without a usable key -- which is exactly the table likely to be
// running REPLICA IDENTITY FULL or NOTHING. Nine hundred unidentifiable updates
// were nine hundred rows, 90% of the table, a finding.
func TestUpdatesWithoutAUsableKeyAreNotCountedAsRows(t *testing.T) {
	var chs []evidence.Change
	for i := 0; i < 900; i++ {
		chs = append(chs, evidence.Change{Seq: i, Operation: evidence.OpUpdate,
			Schema: "public", Table: "orders"})
	}
	f := features.Compute([]evidence.Envelope{{Changes: chs}}, map[string]int{"public.orders": 1000})
	if len(f.Overwritten) != 1 {
		t.Fatalf("expected one relation, got %d", len(f.Overwritten))
	}
	if got := f.Overwritten[0].RowsRewritten; got != 0 {
		t.Errorf("%d rows counted from updates whose row could not be identified", got)
	}
	if got := f.Overwritten[0].RowsUnidentified; got != 900 {
		t.Errorf("unidentified updates report %d, expected 900", got)
	}

	got := rules.EvaluateOverwrite(f, ceiling("public.orders", 500))
	if got.Verdict == rules.VerdictFinding {
		t.Errorf("nine hundred unnameable updates produced a finding: %s", got.Explanation)
	}
	if got.Verdict != rules.VerdictUndecidable {
		t.Errorf("verdict is %q, expected undecidable: uncountable is not small", got.Verdict)
	}
}

// Identified rows are a FLOOR. If the floor already clears the ceiling, the
// verdict is sound whatever could not be counted.
func TestIdentifiedRowsAloneCanBreachTheCeiling(t *testing.T) {
	f := features.Set{Overwritten: []features.RelationOverwrite{{
		Relation: "public.orders", RowsRewritten: 900, RowsUnidentified: 50,
		TableSize: 1000, SizeKnown: true, Share: 0.9}}}
	if got := rules.EvaluateOverwrite(f, ceiling("public.orders", 500)); got.Verdict != rules.VerdictFinding {
		t.Errorf("verdict is %q; 900 identified rows already cross a ceiling of 500", got.Verdict)
	}
}

// Deleting and rewriting are two sentences about one table.
func TestTheDeletionCeilingDoesNotGovernRewrites(t *testing.T) {
	c := rules.DefaultConfig()
	c.Limits = map[string]int{"identity.users": 100} // a DELETION ceiling
	if got := rules.EvaluateOverwrite(rewrote("identity.users", 900, 1000), c); got.Verdict == rules.VerdictFinding {
		t.Errorf("a deletion ceiling raised a rewrite finding: %s", got.Explanation)
	}
}

// Only the relations that produced the verdict travel with it.
func TestOnlyBreachedRelationsTravelWithTheFinding(t *testing.T) {
	f := features.Set{Overwritten: []features.RelationOverwrite{
		{Relation: "a.breached", RowsRewritten: 900, CountExact: true, TableSize: 1000, SizeKnown: true, Share: 0.9},
		{Relation: "b.within", RowsRewritten: 5, CountExact: true, TableSize: 1000, SizeKnown: true, Share: 0.005},
		{Relation: "c.nolimit", RowsRewritten: 10, CountExact: true, TableSize: 1000, SizeKnown: true, Share: 0.01},
	}}
	c := rules.DefaultConfig()
	c.RewriteLimits = map[string]int{"a.breached": 100, "b.within": 500}

	got := rules.EvaluateOverwrite(f, c)
	if len(got.Relations) != 1 || got.Relations[0] != "a.breached" {
		t.Errorf("relations on the finding are %v; only a.breached produced it, and the others "+
			"contaminate the correlation key and the observed span", got.Relations)
	}
}

// A WHOLE-ROW KEY IS NOT A KEY.
//
// Under REPLICA IDENTITY FULL the "key" is every column, so it changes when the
// row changes: one row updated nine hundred times presents nine hundred
// identities and the hot-row false HIGH returns wearing a key. evidence.Change
// carries KeyIsWholeRow to say exactly this, and the counter did not read it.
func TestAWholeRowKeyIsNotAStableIdentity(t *testing.T) {
	col := func(v string) *string { return &v }
	var chs []evidence.Change
	for i := 0; i < 900; i++ {
		v := strconv.Itoa(i)
		chs = append(chs, evidence.Change{Seq: i, Operation: evidence.OpUpdate,
			Schema: "public", Table: "ledger", KeyIsWholeRow: true,
			Key: map[string]*string{"id": col("1"), "amount": col(v)},
			New: map[string]*string{"id": col("1"), "amount": col(v)}})
	}
	f := features.Compute([]evidence.Envelope{{Changes: chs}}, map[string]int{"public.ledger": 1000})
	if got := f.Overwritten[0].RowsRewritten; got != 0 {
		t.Errorf("%d rows counted from a key that changes with the row", got)
	}
	if got := f.Overwritten[0].RowsUnidentified; got != 900 {
		t.Errorf("unidentified updates report %d, expected 900", got)
	}
	if v := rules.EvaluateOverwrite(f, ceiling("public.ledger", 500)).Verdict; v == rules.VerdictFinding {
		t.Errorf("one row updated 900 times under REPLICA IDENTITY FULL produced a finding")
	}
}

// A real key still counts, so the guard above cannot pass by counting nothing.
func TestARealKeyStillIdentifiesRows(t *testing.T) {
	col := func(v string) *string { return &v }
	var chs []evidence.Change
	for i := 1; i <= 900; i++ {
		id := strconv.Itoa(i)
		chs = append(chs, evidence.Change{Seq: i, Operation: evidence.OpUpdate,
			Schema: "public", Table: "ledger",
			Key: map[string]*string{"id": col(id)}, New: map[string]*string{"id": col(id)}})
	}
	f := features.Compute([]evidence.Envelope{{Changes: chs}}, map[string]int{"public.ledger": 1000})
	if got := f.Overwritten[0].RowsRewritten; got != 900 {
		t.Errorf("900 distinct keyed rows report %d rewritten", got)
	}
}

// A proportion nobody can compute is not zero, and a floor is not a measurement.
func TestAnInexactShareIsNotPublishedAsKnown(t *testing.T) {
	c := rules.DefaultConfig()
	c.RewriteLimits = map[string]int{"a.rel": 100}

	unsized := rules.EvaluateOverwrite(features.Set{Overwritten: []features.RelationOverwrite{{
		Relation: "a.rel", RowsRewritten: 900}}}, c)
	if unsized.ProportionKnown {
		t.Errorf("a relation with no known size publishes proportion %v as known", unsized.Proportion)
	}

	floor := rules.EvaluateOverwrite(features.Set{Overwritten: []features.RelationOverwrite{{
		Relation: "a.rel", RowsRewritten: 900, RowsUnidentified: 500,
		TableSize: 1000, SizeKnown: true, Share: 0.9}}}, c)
	if floor.ProportionKnown {
		t.Error("a share computed from a row count that is only a floor publishes as measured")
	}

	// And the exact case still does publish, so the guard is not blanket silence.
	exact := rules.EvaluateOverwrite(rewrote("a.rel", 900, 1000), c)
	if !exact.ProportionKnown || exact.Proportion != 0.9 {
		t.Errorf("an exact share is not published: known=%v proportion=%v",
			exact.ProportionKnown, exact.Proportion)
	}
}

// The ceiling decided it, so nothing about the verdict was estimated — whatever
// the share could or could not say.
func TestConfidenceSurvivesAnInexactShare(t *testing.T) {
	c := rules.DefaultConfig()
	c.RewriteLimits = map[string]int{"a.rel": 100}
	f := rules.EvaluateOverwrite(features.Set{Overwritten: []features.RelationOverwrite{{
		Relation: "a.rel", RowsRewritten: 900}}}, c).WithIdentity("s")
	s, ok := signal.FromFinding(f)
	if !ok {
		t.Fatal("no signal from a high finding")
	}
	if s.Confidence != 1 {
		t.Errorf("confidence is %v; the customer's ceiling decided this and no estimate "+
			"entered into it", s.Confidence)
	}
}

// A FLOOR MUST READ AS A FLOOR.
//
// A thousand-row table rewritten whole, with one usable key among the updates,
// published "1 rows rewritten" and a share of 0.001 -- 0.1% for a table that
// lost all of it, which a dashboard renders as a small incident.
// RowsUnidentified was in the evidence and every number derived from it ignored
// that.
func TestALowerBoundCountSaysSo(t *testing.T) {
	c := rules.DefaultConfig()
	c.RewriteLimits = map[string]int{"public.ledger": 0}
	f := rules.EvaluateOverwrite(features.Set{Overwritten: []features.RelationOverwrite{{
		Relation: "public.ledger", RowsRewritten: 1, RowsUnidentified: 999,
		TableSize: 1000, SizeKnown: true, Share: 0.001,
	}}}, c)

	if !strings.Contains(f.Explanation, "at least") {
		t.Errorf("a count that is a floor is printed as exact: %s", f.Explanation)
	}
	if !strings.Contains(f.Explanation, "lower bounds") {
		t.Errorf("the explanation does not say the share is a lower bound: %s", f.Explanation)
	}
	if !strings.Contains(f.Explanation, "999") {
		t.Errorf("the explanation hides how much could not be counted: %s", f.Explanation)
	}
	// Coverage must not claim the whole relation was seen.
	if f.ProportionCoverage > 0.01 {
		t.Errorf("coverage is %v though 999 of 1000 updates could not be identified",
			f.ProportionCoverage)
	}
}

// The exact case must stay clean, so the wording above is not simply always on.
func TestAnExactCountDoesNotHedge(t *testing.T) {
	c := rules.DefaultConfig()
	c.RewriteLimits = map[string]int{"a.rel": 100}
	f := rules.EvaluateOverwrite(rewrote("a.rel", 900, 1000), c)
	if strings.Contains(f.Explanation, "at least") || strings.Contains(f.Explanation, "lower bound") {
		t.Errorf("an exact count hedges: %s", f.Explanation)
	}
	if f.ProportionCoverage != 1 {
		t.Errorf("coverage is %v on a relation where every update was identified", f.ProportionCoverage)
	}
}

// The evidence itself has to carry the distinction, because a consumer reads
// the fields rather than the sentence.
func TestTheEvidenceMarksAnInexactCount(t *testing.T) {
	col := func(v string) *string { return &v }
	var chs []evidence.Change
	chs = append(chs, evidence.Change{Seq: 0, Operation: evidence.OpUpdate,
		Schema: "public", Table: "ledger",
		Key: map[string]*string{"id": col("1")}, New: map[string]*string{"id": col("1")}})
	for i := 1; i < 100; i++ {
		chs = append(chs, evidence.Change{Seq: i, Operation: evidence.OpUpdate,
			Schema: "public", Table: "ledger"})
	}
	f := features.Compute([]evidence.Envelope{{Changes: chs}}, map[string]int{"public.ledger": 1000})
	if f.Overwritten[0].CountExact {
		t.Error("the evidence reports an exact count beside 99 updates it could not identify")
	}

	clean := features.Compute([]evidence.Envelope{{Changes: chs[:1]}}, map[string]int{"public.ledger": 1000})
	if !clean.Overwritten[0].CountExact {
		t.Error("the evidence reports an inexact count where every update was identified")
	}
}

// THE SCORE IS THE WORST IMPACT, NOT THE WORST BREACH.
//
// The sentence leads with the biggest breach, which is the customer's ceiling
// most exceeded. The proportion is what a dashboard scores, and publishing the
// leading relation's share meant a window that wiped a small table entirely and
// grazed a huge one reported 0.05% — a total loss rendered as trivial, and the
// wiped table not named at all.
func TestTheProportionIsTheWorstImpactAcrossBreaches(t *testing.T) {
	c := rules.DefaultConfig()
	c.RewriteLimits = map[string]int{"a.small": 0, "b.wiped": 0}
	f := rules.EvaluateOverwrite(features.Set{Overwritten: []features.RelationOverwrite{
		{Relation: "a.small", RowsRewritten: 50, CountExact: true,
			TableSize: 100000, SizeKnown: true, Share: 0.0005},
		{Relation: "b.wiped", RowsRewritten: 10, CountExact: true,
			TableSize: 10, SizeKnown: true, Share: 1.0},
	}}, c)

	if f.Proportion != 1 {
		t.Errorf("proportion is %v; b.wiped lost every row and that is the impact a score "+
			"should carry", f.Proportion)
	}
	if !strings.Contains(f.Explanation, "b.wiped") {
		t.Errorf("a relation rewritten in full is not named: %s", f.Explanation)
	}
	if len(f.Relations) != 2 {
		t.Errorf("relations are %v; both breached their ceilings", f.Relations)
	}
}

// A floor must not raise the published score, for the same reason it must not
// lower it: it is not a measurement.
func TestAFloorDoesNotContributeToTheScore(t *testing.T) {
	c := rules.DefaultConfig()
	c.RewriteLimits = map[string]int{"a.exact": 0, "b.floor": 0}
	f := rules.EvaluateOverwrite(features.Set{Overwritten: []features.RelationOverwrite{
		{Relation: "a.exact", RowsRewritten: 5, CountExact: true,
			TableSize: 100, SizeKnown: true, Share: 0.05},
		// A floor whose lower bound ALREADY exceeds the measured relation. It
		// must not become the score -- it is not a measurement -- and it must
		// not be silently ignored either, because the true worst impact is then
		// unknown rather than 5%.
		{Relation: "b.floor", RowsRewritten: 900, RowsUnidentified: 99,
			TableSize: 1000, SizeKnown: true, Share: 0.9},
	}}, c)
	if f.ProportionKnown {
		t.Errorf("proportion %v is published as known while a relation was not exactly "+
			"measured; the worst impact is unknown, not 5%%", f.Proportion)
	}
}

// The structured evidence is what the platform stores and shows, so it hedges
// wherever the sentence does. It said "rewrote 1 rows" beside an explanation
// saying "at least 1" — one claim, published twice, with two confidences.
func TestTheStructuredEvidenceHedgesWithTheSentence(t *testing.T) {
	c := rules.DefaultConfig()
	c.RewriteLimits = map[string]int{"public.ledger": 0}
	f := rules.EvaluateOverwrite(features.Set{Overwritten: []features.RelationOverwrite{{
		Relation: "public.ledger", RowsRewritten: 1, RowsUnidentified: 999,
		TableSize: 1000, SizeKnown: true, Share: 0.001}}}, c)

	var detail string
	for _, ch := range f.Checks {
		if ch.Name == "declared-limit" {
			detail = ch.Detail
		}
	}
	if !strings.Contains(detail, "at least") {
		t.Errorf("the structured evidence states a floor as exact: %q", detail)
	}
	if !strings.Contains(detail, "999") {
		t.Errorf("the structured evidence hides what could not be counted: %q", detail)
	}
	if f.ProportionCoverage != 0 {
		t.Errorf("coverage is %v; distinct rows over update events is not a ratio, and no "+
			"honest denominator exists for updates that cannot be resolved to rows",
			f.ProportionCoverage)
	}
}

// KNOWN ONLY IF EVERYTHING IS KNOWN.
//
// Three rounds found three combinations where the summary claimed more than the
// evidence supported — the leading relation standing in for the worst, a floor
// exceeding the best measurement, and an unsized relation that could be 100%.
// Each was patched and the next appeared. The rule is total now, so this table
// is the whole space rather than a sample of it.
func TestTheProportionIsKnownOnlyWhenEveryBreachIsMeasured(t *testing.T) {
	c := rules.DefaultConfig()
	c.RewriteLimits = map[string]int{"a": 0, "b": 0}
	measured := features.RelationOverwrite{Relation: "a", RowsRewritten: 5, CountExact: true,
		TableSize: 100, SizeKnown: true, Share: 0.05}

	for _, tc := range []struct {
		name  string
		other features.RelationOverwrite
		known bool
	}{
		{"both measured",
			features.RelationOverwrite{Relation: "b", RowsRewritten: 90, CountExact: true,
				TableSize: 100, SizeKnown: true, Share: 0.9}, true},
		{"other is a floor below",
			features.RelationOverwrite{Relation: "b", RowsRewritten: 1, RowsUnidentified: 999,
				TableSize: 1000, SizeKnown: true, Share: 0.001}, false},
		{"other is a floor above",
			features.RelationOverwrite{Relation: "b", RowsRewritten: 900, RowsUnidentified: 99,
				TableSize: 1000, SizeKnown: true, Share: 0.9}, false},
		{"other is unsized",
			features.RelationOverwrite{Relation: "b", RowsRewritten: 900, CountExact: true}, false},
	} {
		got := rules.EvaluateOverwrite(features.Set{
			Overwritten: []features.RelationOverwrite{measured, tc.other}}, c)
		if got.ProportionKnown != tc.known {
			t.Errorf("%s: ProportionKnown is %v, expected %v (proportion %v)",
				tc.name, got.ProportionKnown, tc.known, got.Proportion)
		}
		if !tc.known && got.Proportion != 0 {
			t.Errorf("%s: an unmeasurable worst impact publishes %v", tc.name, got.Proportion)
		}
		if tc.known && got.Proportion != 0.9 {
			t.Errorf("%s: proportion is %v, expected the worst measured share 0.9",
				tc.name, got.Proportion)
		}
	}
}

// A secondary relation must not print a percentage it cannot measure. It showed
// 0.1% for a floor and 0.0% for a relation with no known size, both of which
// read as "barely anything".
func TestSecondaryRelationsDoNotPrintUnmeasuredShares(t *testing.T) {
	c := rules.DefaultConfig()
	c.RewriteLimits = map[string]int{"lead": 0, "b": 0}
	// The lead must have the bigger breach, or the relation under test becomes
	// the lead and the secondary list is not what is being examined.
	lead := features.RelationOverwrite{Relation: "lead", RowsRewritten: 9000, CountExact: true,
		TableSize: 10000, SizeKnown: true, Share: 0.9}

	floor := rules.EvaluateOverwrite(features.Set{Overwritten: []features.RelationOverwrite{lead,
		{Relation: "b", RowsRewritten: 1, RowsUnidentified: 999,
			TableSize: 1000, SizeKnown: true, Share: 0.001}}}, c)
	if !strings.Contains(floor.Explanation, "at least 1 rows, share unknown") {
		t.Errorf("a floor prints an exact share: %s", floor.Explanation)
	}

	unsized := rules.EvaluateOverwrite(features.Set{Overwritten: []features.RelationOverwrite{lead,
		{Relation: "b", RowsRewritten: 900, CountExact: true}}}, c)
	if !strings.Contains(unsized.Explanation, "table size unknown") {
		t.Errorf("an unsized relation prints a share: %s", unsized.Explanation)
	}
	if strings.Contains(unsized.Explanation, "0.0%") {
		t.Errorf("an unsized relation prints 0.0%%, which reads as barely anything: %s",
			unsized.Explanation)
	}
}

// ow builds a window that rewrote n rows of one relation.
func ow(relation string, n int) features.Set {
	return features.Set{Overwritten: []features.RelationOverwrite{
		{Relation: relation, RowsRewritten: n, CountExact: true, TableSize: n * 2, SizeKnown: true, Share: 0.5},
	}}
}

// THE POINT OF THE WHOLE INTEGRATION. With no ceiling declared the detector
// says it cannot judge -- a migration and an attack are the same evidence by
// volume. A content analyser saying the new values are encrypted separates
// them, on the first day, with nothing configured by anyone.
func TestEncryptedValuesRaiseWithNoCeilingDeclared(t *testing.T) {
	f := ow("qw.invoices", 3600)

	blind := rules.EvaluateOverwrite(f, rules.Config{})
	if blind.Verdict != rules.VerdictUndecidable {
		t.Fatalf("precondition: with no ceiling this must be undecidable, got %q", blind.Verdict)
	}

	seeing := rules.EvaluateOverwrite(f, rules.Config{
		Encrypted: []rules.EncryptedColumn{{Relation: "qw.invoices", Column: "memo", Rows: 3600}},
	})
	if seeing.Verdict != rules.VerdictFinding || seeing.Severity != rules.SeverityHigh {
		t.Errorf("encrypted values did not raise: %q/%q -- %s", seeing.Verdict, seeing.Severity, seeing.Explanation)
	}
	if !strings.Contains(seeing.Explanation, "qw.invoices.memo") || !strings.Contains(seeing.Explanation, "encrypted") {
		t.Errorf("the explanation does not name what was found: %q", seeing.Explanation)
	}
	var found bool
	for _, c := range seeing.Checks {
		if c.Name == "content-analysis" && c.Applied && c.Raises {
			found = true
		}
	}
	if !found {
		t.Errorf("no raising content-analysis check on the finding: %+v", seeing.Checks)
	}
}

// IT MAY NEVER SILENCE. An analyser reporting nothing encrypted is not evidence
// that a window is fine: overwriting every row with one word destroys a
// database and is correctly not encryption. A ceiling that was crossed stays
// crossed.
func TestContentAnalysisCannotSilenceAFinding(t *testing.T) {
	f := ow("qw.invoices", 3600)
	cfg := rules.Config{RewriteLimits: map[string]int{"qw.invoices": 400}}
	withCeiling := rules.EvaluateOverwrite(f, cfg)
	if withCeiling.Verdict != rules.VerdictFinding {
		t.Fatalf("precondition: the ceiling alone must raise, got %q", withCeiling.Verdict)
	}
	// An empty verdict list is what "the analyser found nothing" looks like.
	cfg.Encrypted = nil
	if got := rules.EvaluateOverwrite(f, cfg); got.Verdict != rules.VerdictFinding || got.Severity != withCeiling.Severity {
		t.Errorf("an absent encryption verdict changed the finding: %q/%q", got.Verdict, got.Severity)
	}
	// And a verdict about a relation this window never rewrote changes nothing.
	cfg.Encrypted = []rules.EncryptedColumn{{Relation: "qw.somewhere_else", Column: "blob", Rows: 10}}
	got := rules.EvaluateOverwrite(f, cfg)
	if len(got.Encrypted) != 0 {
		t.Errorf("a verdict about an untouched relation was carried onto the finding: %+v", got.Encrypted)
	}
	for _, r := range got.Relations {
		if r == "qw.somewhere_else" {
			t.Errorf("an untouched relation reached the finding's relations: %v", got.Relations)
		}
	}
}

// A SAMPLE PROVES PRESENCE, NEVER TOTALITY. The analyser saw part of the
// window, so the sentence says encryption was found among the values -- not
// that every row carries it, which a sample cannot establish.
func TestASampledVerdictClaimsPresenceNotTotality(t *testing.T) {
	f := ow("qw.invoices", 400000)
	whole := rules.EvaluateOverwrite(f, rules.Config{
		Encrypted: []rules.EncryptedColumn{{Relation: "qw.invoices", Column: "memo", Rows: 400000}},
	})
	part := rules.EvaluateOverwrite(f, rules.Config{
		Encrypted: []rules.EncryptedColumn{{Relation: "qw.invoices", Column: "memo", Rows: 900, Sampled: true}},
	})
	if !strings.Contains(whole.Explanation, "the values now held by") {
		t.Errorf("an unsampled verdict should speak for the window: %q", whole.Explanation)
	}
	if !strings.Contains(part.Explanation, "were found among") {
		t.Errorf("a sampled verdict must not speak for rows it never saw: %q", part.Explanation)
	}
	if whole.FindingID != "" && whole.FindingID == part.FindingID {
		t.Error("a sampled and an unsampled verdict share an identity")
	}
}

// The verdict is evidence, so it is part of the identity: two windows alike in
// every other way but differing in what an analyser found are two findings.
func TestTheEncryptionVerdictIsPartOfTheIdentity(t *testing.T) {
	f := ow("qw.invoices", 3600)
	base := rules.EvaluateOverwrite(f, rules.Config{}).WithIdentity("db")
	enc := rules.EvaluateOverwrite(f, rules.Config{
		Encrypted: []rules.EncryptedColumn{{Relation: "qw.invoices", Column: "memo", Rows: 3600}},
	}).WithIdentity("db")
	other := rules.EvaluateOverwrite(f, rules.Config{
		Encrypted: []rules.EncryptedColumn{{Relation: "qw.invoices", Column: "notes", Rows: 3600}},
	}).WithIdentity("db")
	if base.FindingID == enc.FindingID {
		t.Error("finding an encrypted column did not change the identity")
	}
	if enc.FindingID == other.FindingID {
		t.Error("two different encrypted columns share an identity")
	}
}

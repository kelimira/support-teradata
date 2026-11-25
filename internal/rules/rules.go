// Package rules turns a feature set into a finding, or into a recorded reason
// for not producing one.
//
// The design calls this a **recorder with a discriminator, not a detector**.
// Every bulk deletion produces a record; only some produce a finding. That
// distinction is load-bearing rather than stylistic: the recovery boundary has
// to exist whether or not detection fires, because the boundary is what the
// recovery side actually consumes.
//
// Two discriminators ship, per the design's own YAGNI call — proportion and
// delete-then-refill — with the other three deferred until the corpus shows they
// are needed. Adding one is a function and a Check, not a plugin registry.
//
// Every discriminator records its outcome on the finding even when it does not
// suppress, and especially when it could not run. A discriminator that silently
// suppressed would make a missing finding indistinguishable from a finding that
// was never generated, which is the failure this package is shaped to avoid.
package rules

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	"github.com/elastio/database-monitoring-agent/internal/enrich"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
)

// Severity is deliberately coarse. A finer scale invites tuning that the corpus
// cannot justify.
type Severity string

const (
	SeverityHigh   Severity = "high"
	SeverityMedium Severity = "medium"
	SeverityNone   Severity = "none"
)

// Verdict is what the rule stage concluded.
type Verdict string

const (
	// VerdictFinding: destruction to report.
	VerdictFinding Verdict = "finding"

	// VerdictSuppressed: destruction observed, and a discriminator explained it.
	// The record still exists — this is not "nothing happened".
	VerdictSuppressed Verdict = "suppressed"

	// VerdictBelowThreshold: destruction observed, too small to report.
	VerdictBelowThreshold Verdict = "below_threshold"

	// VerdictNoDestruction: nothing was destroyed, and nothing suggests otherwise.
	VerdictNoDestruction Verdict = "no_destruction"

	// VerdictObservationWithGap: a relation lost rows the stream never carried.
	//
	// PostgreSQL does not replicate DDL, so a dropped or detached partition
	// empties a table and emits nothing. Reporting no_destruction there asserts
	// absence; reporting a finding claims a visibility we do not have. This is
	// the third outcome, and it exists because absence of evidence and evidence
	// of absence are otherwise indistinguishable — and one of them is an attack.
	VerdictObservationWithGap Verdict = "observation_with_gap"

	// VerdictUndecidable: destruction observed, but the signal the decision needs
	// was not available. Distinct from "below threshold" — one is a measurement,
	// the other is the absence of one, and collapsing them would let a missing
	// table size read as a small deletion.
	VerdictUndecidable Verdict = "undecidable"
)

// Check is one discriminator's outcome, recorded whether or not it fired.
type Check struct {
	Name string `json:"name"`

	// Applied is false when the discriminator could not run at all. Reason then
	// says why. A check that could not run is not a check that passed.
	Applied bool   `json:"applied"`
	Reason  string `json:"reason,omitempty"`

	// Suppresses is true when this discriminator explains the destruction.
	Suppresses bool `json:"suppresses"`

	// Raises is true when this check is the reason there IS a finding rather
	// than a reason there is not.
	//
	// Every other check here explains destruction away. A declared limit does
	// the opposite, and without this it rendered in a suppressor's vocabulary:
	// a relation that removed 8000 rows against a limit of 500 printed as "not
	// matched", which reads as the breach not having happened. That is the one
	// line an operator most needs to be unambiguous.
	Raises bool   `json:"raises,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// RulesetVersion and FeatureVersion identify what produced a verdict.
//
// A finding is meant to be defensible months later, and "the rule said so" is
// only defensible if which rule can be established. Bump RulesetVersion when a
// verdict could change for input that did not; bump FeatureVersion when a feature
// value could.
//
// THE TWO CLAUSES OVERLAP, and reading them as exclusive is how a bump gets
// missed. A change in this package moves a verdict directly. A change in
// internal/features moves a feature value AND, through it, usually a verdict --
// which satisfies the wording of the first clause without the ruleset having
// changed at all. The finding id carries both versions, so the question to ask
// is not "did a verdict change" but "which of the two things that produce a
// verdict did I edit". Edit features, bump FeatureVersion; edit rules, bump
// RulesetVersion; edit both, bump both.
//
// RulesetVersion 9 -> 10 on 2026-11-23: a learned per-relation profile
// (Config.Profile, profile.go) can explain a relation the threshold would have
// raised on, so the same evidence can produce a different verdict.
//
// RulesetVersion 8 -> 9: confirmed integrity failures in sampled replicated
// inserts and updates produce a distinct corruption finding.
//
// RulesetVersion 3 -> 4 on 2026-08-31: how a finding selects and publishes its
// proportion changed, so the same evidence produces different output. Missed on
// the change itself for the fourth time on this branch, which is the argument
// for the rule being stated first rather than explained afterwards.
//
// BOTH moved AGAIN on 2026-08-31 when the overwrite detector was simplified:
// RelationOverwrite went from ten fields to five and gained RowsUnidentified,
// and the rule was rewritten around a separate rewrite ceiling. Missed on the
// simplification itself and caught by review -- the third time on this branch,
// which is why the paragraph above now says "edit both, bump both" first.
//
// BOTH moved on 2026-08-31 for the second detector: internal/features gained the
// per-relation overwrite record (FeatureVersion 2 -> 3) and this package gained
// a second evaluator and a detector field in the identity (RulesetVersion 1 ->
// 2). Edit both, bump both -- the rule the paragraph above exists to state, and
// missed on this branch's first two commits.
//
// RulesetVersion 7 -> 8 on 2026-09-02: a content analyser's verdict now
// reaches the overwrite detector, so a window whose rewritten values are
// encrypted is a finding whatever ceiling was or was not declared. Identical
// evidence plus a verdict publishes different output.
//
// RulesetVersion 6 -> 7 on 2026-09-02: the coverage record carries its
// lineage -- a position means nothing outside one, and failover can reissue
// a position on a new history -- and the gap's sentence is derived from the
// same record as its structured check, where it had still been the
// terminal's server-based wording and could say "never read" beside a check
// saying the ledger holds it. Same outside review, third round.
//
// RulesetVersion 5 -> 6 on 2026-09-02: the coverage record's boundary is now
// the position Quell's ledger durably holds, with the server's confirmed
// position carried separately; it had published the server's position as
// what Quell observed, which is false whenever the ledger is ahead of the
// acknowledgement -- the very state the ledger exists to allow. Found by the
// same outside review, one round later.
//
// RulesetVersion 4 -> 5 on 2026-09-02: the declared-limit check names a ceiling
// that refill overruled (#211), every finding carries the rule that closed its
// window (#212), and a coverage gap is a rules-shaped result with its own
// identity (#214, corrected here). Identical evidence publishes different
// output across that boundary. Missed on all three and found by an outside
// review -- the case the paragraph above exists to prevent, again.
//
// FeatureVersion 1 -> 2 on 2026-08-31: PR #191 made refill revocable by a later
// delete and turned churn from a set into a count, then the truncate path got
// the same treatment. Identical evidence produces different RowsChurned,
// different Refilled, and different verdicts across that boundary. The bump was
// missed on #191 itself and found by an outside review -- exactly the case the
// paragraph above now exists to prevent.
const (
	RulesetVersion = "10"
	FeatureVersion = "4"
)

// EncryptedColumn is a content analyser's verdict about one column a window
// rewrote: the values it now holds are encrypted.
//
// Quell does not compute this and cannot. The change log carries the bytes;
// reading them is content analysis, which happens outside the decision path
// and arrives here as recorded evidence -- the same treatment table sizes get,
// and for the same reason: the finding must be reproducible from the record
// months later.
type EncryptedColumn struct {
	Relation string `json:"relation"`
	Column   string `json:"column"`
	// Rows is how many rewritten rows contributed values to the verdict.
	Rows int `json:"rows"`
	// Sampled is true when the analyser saw part of the window rather than
	// all of it. The claim is then "encryption is present", never "every row
	// is encrypted" -- a sample can prove the first and never the second.
	Sampled bool `json:"sampled"`
	// FirstCommit and LastCommit are the earliest and latest transaction
	// that contributed a value to the verdict on this column. When Sampled,
	// they bound the sample, and a transaction outside them may also have
	// written to the column. Context, not identity: neither changes the
	// finding id. Absent when the values could not be placed in a
	// transaction of the window.
	FirstCommit *Point `json:"first_commit,omitempty"`
	LastCommit  *Point `json:"last_commit,omitempty"`
}

// Coverage is one observation of a hole in the record. Each observation is
// its own event with its own time; grouping observations into an episode is
// the platform's correlation, as it is for every other finding.
type Coverage struct {
	Slot string `json:"slot"`
	// Lineage is the history the positions below belong to. A position is
	// meaningful only within one -- a failover can reissue a position on a
	// new history -- which is why transaction identity is (source, lineage,
	// position) and why this record must say which one it means.
	Lineage string `json:"lineage"`
	// Reason is "lost" -- the server discarded write-ahead log the slot still
	// required -- or "missing", the slot is gone.
	Reason string `json:"reason"`
	// ObservedAt is when quell-stream looked, RFC 3339 in UTC. Explicit
	// rather than borrowed from a commit time, because a gap has no commit.
	ObservedAt string `json:"observed_at"`
	// LastAccepted is the last position Quell's ledger durably holds for this
	// source -- the boundary Quell can vouch for. Evidence after it is
	// unknown. It survives a vanished slot, because the ledger is Quell's.
	// Empty only when the ledger holds nothing for the source.
	LastAccepted string `json:"last_accepted,omitempty"`
	// ServerConfirmed is PostgreSQL's confirmed_flush_lsn for the slot: what
	// the server was told had been consumed. Server state, carried for
	// context, and NOT what Quell observed -- the ledger is written before
	// the acknowledgement is sent, so this can trail LastAccepted, and it
	// was once published as the boundary. Empty for a vanished slot.
	ServerConfirmed string `json:"server_confirmed,omitempty"`
}

// Finding is the versioned output of the rule stage.
type Finding struct {
	// FindingID is derived from the evidence, never random and never a clock, so
	// that replaying the same window produces the same identifier. A finding
	// whose id changes on replay cannot be deduplicated or cross-referenced.
	FindingID string `json:"finding_id"`

	RulesetVersion string `json:"ruleset_version"`
	FeatureVersion string `json:"feature_version"`

	// Detector names which detector produced this finding.
	//
	// It was a package constant while Quell shipped one, which made "detectors
	// are independent" a claim nothing could check: every signal named the same
	// origin whatever produced it. A second detector is what turns the constant
	// into data, and the field is what the platform correlates on.
	Detector string `json:"detector"`

	SourceID string `json:"source_id,omitempty"`

	Verdict  Verdict  `json:"verdict"`
	Severity Severity `json:"severity"`

	// Tables is the per-relation breakdown the design's Finding schema specifies.
	// It is the answer to "how much of WHICH table", which no window-level
	// aggregate can give.
	Tables []features.RelationDestruction `json:"tables"`

	// The evidence, carried whether or not a finding was produced, because the
	// recovery boundary is consumed independently of detection.
	//
	// Relations is what was DESTROYED. RelationsTouched is everything the window
	// saw, and the two are different: reporting the second as the first named an
	// attacker's own ransom-note table as a victim on mal-05.
	Relations []string `json:"relations"`

	// DecidingLimits names the customer ceilings that produced this verdict,
	// as "relation=limit". Part of the identity, because a finding printing a
	// different limit is a different finding.
	DecidingLimits []string `json:"deciding_limits,omitempty"`

	// Overwritten is the second detector's per-relation evidence, carried so a
	// finding can be identified and correlated by relation rather than only by
	// source. Empty for the deletion detector.
	Overwritten      []features.RelationOverwrite `json:"overwritten,omitempty"`
	RelationsTouched []string                     `json:"relations_touched"`

	// Deleted rows and truncated RELATIONS are counted separately and never
	// summed. A truncate carries no row count in the replication stream, so
	// adding it to a row total produces a number that is simply wrong: mal-04
	// truncates four relations holding 8,580 rows and the summed field reported
	// "4 rows removed", a 2,145x understatement of the field the recovery
	// boundary is consumed from.
	RowsDeleted int `json:"rows_deleted"`

	// RelationsTruncated counts distinct RELATIONS, not truncate operations.
	// features.Set.Truncates is the operation count, and a reload that truncates
	// one table six times has Truncates == 6 — printing that as "6 relations
	// truncated" is the same wrong-units error as summing truncates with rows,
	// one level down.
	RelationsTruncated int `json:"relations_truncated"`

	Proportion      float64 `json:"proportion"`
	ProportionKnown bool    `json:"proportion_known"`

	// ProportionCoverage is carried because the explanation quotes it, and a
	// JSON consumer seeing proportion 0 with no coverage cannot tell a measured
	// zero from an unresolved denominator.
	ProportionCoverage float64 `json:"proportion_coverage"`

	// Gaps is destruction the stream could not witness, carried WHATEVER the
	// verdict. A window that destroyed something visibly and also lost rows to a
	// dropped partition has both facts to report, and the second must not be
	// discarded because the first exists.
	Gaps []Gap `json:"gaps,omitempty"`

	// Observed is what the stream carried about the destruction: which
	// transactions did it, and the span they cover. Facts, not estimates — see
	// the type's own comment for why that distinction is kept sharp.
	Observed *Observed `json:"observed,omitempty"`

	// WindowClosedBy names the rule that bounded the window this finding was
	// judged over. A ceiling is rows PER WINDOW, and for a long time nothing
	// said what a window was -- two outside reviews found the same hole. The
	// contract: a window is what one run judges. "end of input" on the direct
	// path, where the operator's cadence is the window; "idle 2s" on the bus
	// path, where the window is everything until the stream has been quiet
	// that long. Context, not evidence: it is not part of the identity, so the
	// same window read from the file and from the bus is still one finding.
	WindowClosedBy string `json:"window_closed_by,omitempty"`

	// Encrypted is what a content analyser said about the values this window
	// wrote. It RAISES and never suppresses: an analyser reporting "not
	// encrypted" is not evidence that a window is fine, because overwriting
	// every row with one word destroys a database just as thoroughly and is
	// correctly not encryption. Silence here must stay silence.
	Encrypted     []EncryptedColumn `json:"encrypted_columns,omitempty"`
	Corrupted     []CorruptedColumn `json:"corrupted_columns,omitempty"`
	RowsCorrupted *int              `json:"rows_corrupted,omitempty"`

	// Coverage is the record's own hole, on a coverage-gap finding: which
	// slot, why, when it was observed, and the last position acknowledged --
	// everything after that position is unobserved. Part of the identity,
	// because every gap on a source hashed to one id without it, and a new
	// blind period after recovery would have deduplicated into an old one.
	Coverage *Coverage `json:"coverage,omitempty"`

	// Oversized is the transactions this window counted rather than held, on
	// an oversized-transaction observation. Part of the identity: it is all
	// the observation says.
	Oversized *Oversized `json:"oversized,omitempty"`

	// Checks is every discriminator that was considered. Named
	// benign_patterns_checked in the design: the point is that a suppressed
	// finding explains itself.
	Checks []Check `json:"benign_patterns_checked"`

	// Explanation is one human sentence. Not a template over the checks — a
	// reader should not have to reconstruct the reasoning from a list.
	Explanation string `json:"explanation"`
}

// WithObserved attaches what the stream carried about the destruction.
//
// Separate from Evaluate because the rule stage judges a feature SET, which has
// already discarded the individual transactions. A caller holding the envelopes
// can supply them; one holding only features cannot, and must not be made to
// invent them.
func (f Finding) WithObserved(envelopes []evidence.Envelope) Finding {
	o := Observe(envelopes)
	if f.Detector == DetectorBulkOverwrite {
		// Scoped to the relations this finding is about: any UPDATE at all
		// marked an envelope interesting, so an unrelated write set the
		// observed start of a rewrite that happened later.
		o = ObserveRewritesOf(envelopes, f.Relations)
	}
	if o.Transactions > 0 {
		f.Observed = &o
	}
	return f
}

// WithIdentity stamps the finding with its source and a derived id.
//
// The id is a hash of what the finding says, not of when it was made: the same
// window replayed must produce the same id, or deduplication and cross-reference
// both break. sourceID is included because the same shape of destruction on two
// databases is two findings.
func (f Finding) WithIdentity(sourceID string) Finding {
	f.SourceID = sourceID

	h := sha256.New()
	// The DETECTOR is in the identity because two detectors judging one window
	// are two findings, not one seen twice. Without it, a deletion finding and
	// an overwrite finding on the same source and verdict collided.
	fmt.Fprintf(h, "%s\x00%s\x00%s\x00%s\x00%s\x00",
		RulesetVersion, FeatureVersion, f.Detector, sourceID, f.Verdict)
	// Overwrite evidence, for the same reason RowsChurned is below: it changes
	// the verdict and the sentence. Two HIGH overwrite findings on different
	// relations shared one id until this was hashed.
	for _, o := range f.Overwritten {
		// TableSize and Share are in here because they change the SENTENCE:
		// 900 rows of 1000 and 900 of 1200 are 90% and 75%, two findings that
		// printed different evidence and deduplicated as one.
		fmt.Fprintf(h, "o:%s\x00%d\x00%d\x00%t\x00%d\x00%.4f\x00",
			o.Relation, o.RowsRewritten, o.RowsUnidentified, o.SizeKnown, o.TableSize, o.Share)
	}
	for _, l := range f.DecidingLimits {
		fmt.Fprintf(h, "lim:%s\x00", l)
	}
	for _, t := range f.Tables {
		// RowsChurned is in the identity because it CHANGES THE VERDICT.
		//
		// Churn is subtracted from the destruction a finding is judged on, so
		// two findings with identical relations, deletions and sizes can differ
		// in the share they report and in the sentence they print. Measured
		// when it was left out: 700 rows deleted with and without 100 of them
		// churned produced the same id -- one saying "up to 70.0%", the other
		// "700 rows deleted (100 of them rows this window had itself inserted),
		// up to 60.0%".
		//
		// It is the same collision the gaps note below records, one field
		// later: a new input to the verdict was added to the breakdown and not
		// to the identity, so a consumer deduplicating on finding_id collapses
		// the un-excused report into the excused one.
		fmt.Fprintf(h, "%s\x00%d\x00%d\x00%t\x00%d\x00%t\x00",
			t.Relation, t.RowsDeleted, t.RowsChurned, t.Truncated, t.TableSize, t.SizeKnown)
	}

	// Gaps are part of the identity, and leaving them out was a real collision.
	// Measured: a window with one row deleted, with and without a 1,000-row
	// silent collapse beside it, produced the SAME id -- same verdict, same
	// tables -- while exiting 0 and 3. Deduplicating on that id collapses a gap
	// report into a no-gap report, which is the one direction that loses the
	// evidence nobody else can supply.
	//
	// The separator is defensive rather than load-bearing, and removing it is an
	// EQUIVALENT mutation today -- checked, not assumed. A table entry always
	// writes five fields and a gap two, so a gaps-list cannot be read as a
	// tables-list at the current arities. It is kept because that argument
	// depends on field counts nobody is obliged to preserve: add a field to Gap,
	// or drop one from the table entry, and the separator becomes the only thing
	// preventing a collision.
	fmt.Fprint(h, "\x01gaps\x00")
	for _, g := range f.Gaps {
		fmt.Fprintf(h, "%s\x00%d\x00", g.Relation, g.Unexplained)
	}
	// A learned profile is an input to the verdict, so what it said is in the
	// identity. Absent when no profile was consulted, which keeps every id a
	// profile-less evaluation produced unchanged.
	for _, c := range f.Checks {
		if c.Name == checkLearnedTurnover {
			fmt.Fprintf(h, "\x01learned\x00%t\x00%s\x00", c.Suppresses, c.Detail)
		}
	}
	for _, e := range f.Encrypted {
		fmt.Fprintf(h, "\x01enc\x00%s\x00%s\x00%d\x00%t\x00", e.Relation, e.Column, e.Rows, e.Sampled)
	}
	for _, c := range f.Corrupted {
		fmt.Fprintf(h, "\x01corrupt\x00%s\x00%s\x00%d\x00%t\x00", c.Relation, c.Column, c.Values, c.Sampled)
	}
	if c := f.Coverage; c != nil {
		fmt.Fprintf(h, "\x01coverage\x00%s\x00%s\x00%s\x00%s\x00%s\x00%s\x00",
			c.Slot, c.Lineage, c.Reason, c.ObservedAt, c.LastAccepted, c.ServerConfirmed)
	}
	if o := f.Oversized; o != nil {
		fmt.Fprintf(h, "\x01oversized\x00%d\x00%d\x00%d\x00%d\x00",
			o.BytesSeen, o.MemoryLimitBytes, o.BudgetBytes, o.RecommendedTaskMemoryMiB)
		rels := make([]string, 0, len(o.RowsByRelation))
		for rel := range o.RowsByRelation {
			rels = append(rels, rel)
		}
		sort.Strings(rels)
		for _, rel := range rels {
			fmt.Fprintf(h, "rows:%s\x00%d\x00", rel, o.RowsByRelation[rel])
		}
		for _, t := range o.Transactions {
			fmt.Fprintf(h, "t:%s\x00%s\x00%s\x00%d\x00%d\x00%d\x00",
				t.TransactionRef, t.CommitPosition, t.CommitTime, t.Changes, t.BytesSeen, t.HeldBytes)
			for _, r := range t.Relations {
				fmt.Fprintf(h, "r:%s\x00%d\x00%d\x00%d\x00%d\x00%d\x00",
					r.Relation, r.Inserted, r.Updated, r.Deleted, r.Truncated, r.BytesSeen)
			}
		}
	}
	f.FindingID = hex.EncodeToString(h.Sum(nil))[:16]
	return f
}

func plural(n int, noun string) string {
	if n == 1 {
		return fmt.Sprintf("1 %s", noun)
	}
	return fmt.Sprintf("%d %ss", n, noun)
}

// unexplainedProportion is the largest share of any relation that was destroyed
// and NOT accounted for by a discriminator.
//
// Returns known=false when any unexplained relation had no size, for the same
// reason the window-level version does: an unknown denominator is not a small
// one, and a stream carries no catalog, so this is the common case rather than
// the edge. coverage is the share of unexplained relations whose size was known.
func unexplainedProportion(f features.Set, rels []string) (proportion float64, known bool, coverage float64) {
	unexplained := map[string]bool{}
	for _, rel := range rels {
		unexplained[rel] = true
	}

	if len(unexplained) == 0 {
		// Nothing unexplained, so there is no unaccounted destruction to judge.
		// Removing this guard is an EQUIVALENT MUTATION, and no test pins it.
		// Without it the loop below is a no-op, the emptiness makes
		// sized == len(unexplained) trivially true, and the only difference is a
		// NaN coverage that is never read because it is consulted only when
		// known is false. Kept because it makes the function total on its own
		// terms rather than by accident of arithmetic.
		//
		// An earlier version of this comment also claimed the branch was
		// REACHABLE, citing a truncate with no refill. That was wrong, and a
		// review proved it: such a truncate puts its relation INTO
		// UnrefilledRelations, so a suppressor always fires first and this
		// function is never called. Verified exhaustively over all 9,330 change
		// sequences of length <= 5 across two relations -- zero reach it. The
		// branch is dead in practice, and saying otherwise justified keeping it
		// on a false premise.
		return 0, true, 1
	}

	// Iterate the UNEXPLAINED relations, not the Destroyed array, so a relation
	// listed as unrefilled with no matching breakdown entry is unknown rather
	// than absent. Reading it the other way round returned "nothing unexplained"
	// for exactly that case — the absence-scored-as-zero defect this package has
	// now hit three times, here in the code written to fix its third instance.
	sized := 0
	byRelation := make(map[string]features.RelationDestruction, len(f.Destroyed))
	for _, d := range f.Destroyed {
		byRelation[d.Relation] = d
	}
	for rel := range unexplained {
		d, ok := byRelation[rel]
		if !ok || !d.SizeKnown {
			continue
		}
		sized++
		if p := unexplainedShare(d); p > proportion {
			proportion = p
		}
	}
	return proportion, sized == len(unexplained), float64(sized) / float64(len(unexplained))
}

// unexplainedShare is how much of a relation this window destroyed that it had
// not itself created.
//
// Churned rows -- deleted after being inserted in the same window -- are
// subtracted, because destroying a row you created in the same breath is not
// destruction of stored data. A test-data reseed cycling its own rows is the
// case this exists for: ben-14 removes 912 rows of which it inserted 684, so
// what it actually took from the table is 228.
//
// SUBTRACTION RATHER THAN SUPPRESSION, deliberately. A veto is all-or-nothing
// and needs a threshold to fire; this needs neither, and it keeps the part that
// IS destruction visible. ben-14 still destroyed the original seed, and a
// reseed that wiped a customer's table would still be reported, because the
// rows it did not create are still counted.
//
// A truncate carries no row count, so it is left alone: Proportion is already a
// ceiling of 1 there and no churn arithmetic applies.
func unexplainedShare(d features.RelationDestruction) float64 {
	if d.Truncated || d.RowsChurned <= 0 || d.RowsDeleted <= 0 || d.TableSize <= 0 {
		return d.Proportion
	}
	stored := d.RowsDeleted - d.RowsChurned
	if stored <= 0 {
		// Everything it removed, it had created. Nothing stored was destroyed.
		return 0
	}
	share := float64(stored) / float64(d.TableSize)
	if share > 1 {
		share = 1
	}
	return share
}

// storedRemoved is the destruction a declared limit is judged on: rows removed
// that this same window did not create. It is unexplainedShare's numerator, kept
// as a count because a limit is a count and needs no denominator.
func storedRemoved(d features.RelationDestruction) int {
	if n := d.RowsDeleted - d.RowsChurned; n > 0 {
		return n
	}
	return 0
}

// limitBreach is one relation that removed more than the customer said it would.
type limitBreach struct {
	Relation string
	Rows     int // what the window did to the relation, in the detector's own unit
	Limit    int // what the customer allowed
}

// exceeded is the one comparison every detector with a declared ceiling makes.
//
// Relations past their ceiling come back biggest excess first, by name on a
// tie, so the relation a finding leads with does not depend on the order the
// features arrived in. Relations with no ceiling come back separately: "nobody
// said" is a different answer from "within", and a detector turns it into
// UNDECIDABLE rather than silence. Three detectors each carried this loop, and
// two of them ranked the worst breach in their own way.
func exceeded(rows map[string]int, ceilings map[string]int) (over []limitBreach, undeclared []string) {
	for rel, n := range rows {
		lim, ok := ceilings[rel]
		if !ok {
			undeclared = append(undeclared, rel)
			continue
		}
		if n > lim {
			over = append(over, limitBreach{Relation: rel, Rows: n, Limit: lim})
		}
	}
	sort.Slice(over, func(i, j int) bool {
		if ei, ej := over[i].Rows-over[i].Limit, over[j].Rows-over[j].Limit; ei != ej {
			return ei > ej
		}
		return over[i].Relation < over[j].Relation
	})
	sort.Strings(undeclared)
	return over, undeclared
}

// crossedLimits reports the relations that exceeded a limit declared for them.
//
// Only relations that were NOT repopulated are judged. A reload removes and
// replaces, and this file has already paid once for a verdict that took its
// severity from a relation it had just finished explaining.
//
// A truncate is skipped rather than judged: it carries no row count, so there is
// nothing to compare against a row limit. declaredLimitCheck says so out loud
// instead of letting the silence read as a limit that held.
//
// f.Destroyed is built from a sorted relation list, so the result is stable and
// a finding derived from it replays byte for byte.
func crossedLimits(f features.Set, limits map[string]int) []limitBreach {
	if len(limits) == 0 {
		return nil
	}
	rows := make(map[string]int, len(f.Destroyed))
	for _, d := range f.Destroyed {
		if d.Refilled || d.Truncated {
			continue
		}
		rows[d.Relation] = storedRemoved(d)
	}
	over, _ := exceeded(rows, limits)
	return over
}

// describeBreaches renders breaches for a finding's explanation.
func describeBreaches(bs []limitBreach) string {
	parts := make([]string, 0, len(bs))
	for _, b := range bs {
		parts = append(parts, fmt.Sprintf("%s removed %d against a declared limit of %d", b.Relation, b.Rows, b.Limit))
	}
	return strings.Join(parts, "; ")
}

// declaredLimitCheck is the customer-declared discriminator: they state the most
// they expect a relation to lose, and crossing it is a finding no denominator is
// needed to reach.
//
// It never suppresses. Applied is false when no declared limit could be brought
// to bear at all, because a limit nobody configured is not a limit that passed.
func declaredLimitCheck(f features.Set, limits map[string]int) Check {
	c := Check{Name: "declared-limit"}

	// OVERRULED is a relation that crossed its ceiling AND was explained by
	// refill. The refill wins -- a reload looks exactly like this -- but the
	// customer who declared the ceiling is told, in the record, that it was
	// crossed and why nothing was raised. It used to be skipped in silence,
	// and "why did nothing fire?" had no answer outside the source code.
	var overruled []limitBreach
	judged, truncated := 0, 0
	for _, d := range f.Destroyed {
		lim, ok := limits[d.Relation]
		if !ok {
			continue
		}
		if d.Refilled {
			if n := storedRemoved(d); !d.Truncated && n > lim {
				overruled = append(overruled, limitBreach{Relation: d.Relation, Rows: n, Limit: lim})
			}
			continue
		}
		if d.Truncated {
			truncated++
			continue
		}
		judged++
	}
	sort.Slice(overruled, func(i, j int) bool { return overruled[i].Relation < overruled[j].Relation })

	breaches := crossedLimits(f, limits)
	switch {
	case judged == 0 && truncated == 0 && len(overruled) == 0:
		c.Reason = "no declared limit covers any relation destroyed in this window"
		return c
	case judged == 0 && len(overruled) == 0:
		c.Reason = fmt.Sprintf("%d relation(s) with a declared limit were truncated, and a truncate carries no row count to compare against one", truncated)
		return c
	}
	c.Applied = true
	var parts []string
	switch {
	case len(breaches) > 0:
		c.Raises = true
		parts = append(parts, describeBreaches(breaches))
	case judged > 0:
		parts = append(parts, fmt.Sprintf("%d relation(s) stayed within the limit declared for them", judged))
	}
	if len(overruled) > 0 {
		parts = append(parts, describeBreaches(overruled)+"; explained by refill, not raised")
	}
	if truncated > 0 {
		parts = append(parts, fmt.Sprintf("%d truncated relation(s) carry no row count to compare", truncated))
	}
	c.Detail = strings.Join(parts, ". ")
	return c
}

// truncatedRelations counts distinct relations truncated, not truncate calls.
func truncatedRelations(f features.Set) int {
	n := 0
	for _, d := range f.Destroyed {
		if d.Truncated {
			n++
		}
	}
	return n
}

// Gap is a relation that lost rows no event accounts for.
type Gap struct {
	Relation    string `json:"relation"`
	Unexplained int64  `json:"unexplained_rows"`
	Reason      string `json:"reason"`
}

// gapSuffix appends the gap warning to any explanation.
//
// Every verdict that quantifies destruction is quantifying what the STREAM
// carried. Where rows also left without events, that number is a bound on what
// was seen and not on what happened, and an explanation that stops at the first
// would be read as the second.
func (f Finding) gapSuffix() string {
	if len(f.Gaps) == 0 {
		return ""
	}
	var rows int64
	var rels []string
	for _, g := range f.Gaps {
		rows += g.Unexplained
		rels = append(rels, g.Relation)
	}
	return fmt.Sprintf(". SEPARATELY, %d row(s) left %v with no event to explain them, so this percentage bounds only what the stream could see",
		rows, rels)
}

// Destruction renders what was destroyed without summing incommensurable units.
func (f Finding) Destruction() string {
	switch {
	case f.RowsDeleted > 0 && f.RelationsTruncated > 0:
		return fmt.Sprintf("%d rows deleted%s, and %s truncated",
			f.RowsDeleted, f.churnNote(), plural(f.RelationsTruncated, "relation"))
	case f.RelationsTruncated > 0:
		return fmt.Sprintf("%s truncated", plural(f.RelationsTruncated, "relation"))
	default:
		return fmt.Sprintf("%s deleted%s", plural(f.RowsDeleted, "row"), f.churnNote())
	}
}

// churnNote says how much of the destruction removed rows the window itself
// created, when that is enough of it to change how a reader should take the
// number.
//
// A count with no context invites the wrong conclusion in both directions. "912
// rows deleted" reads as a wipe when 684 of them were inserted moments earlier
// by the job doing the deleting; and hiding that entirely would let a real wipe
// borrow the excuse. Stating it is the posture the design argues for elsewhere:
// attributes, not vetoes.
func (f Finding) churnNote() string {
	churned := 0
	for _, t := range f.Tables {
		churned += t.RowsChurned
	}
	if churned == 0 || f.RowsDeleted == 0 {
		return ""
	}
	// Only when it is a real share of the whole. Mentioning three churned rows
	// out of nine hundred is noise in a sentence people have to read quickly.
	if float64(churned)/float64(f.RowsDeleted) < 0.1 {
		return ""
	}
	return fmt.Sprintf(" (%d of them rows this window had itself inserted)", churned)
}

// SuppressedBy returns the discriminators that explained the destruction.
func (f Finding) SuppressedBy() []string {
	var out []string
	for _, c := range f.Checks {
		if c.Suppresses {
			out = append(out, c.Name)
		}
	}
	sort.Strings(out)
	return out
}

// Config holds the tunable values.
//
// ProportionThreshold is FITTED TO THE AUTHORED CORPUS and that is a real
// limitation rather than a caveat.
//
// Benign proportion reaches **1.000**, not 0.573 — ben-11, ben-12 and ben-14 all
// destroy an entire relation, and they are ordinary ETL reloads and test-data
// reseeds. An earlier version of this comment quoted 0.573 as the ceiling, which
// was the maximum among the benign scenarios the refill discriminator had ALREADY
// removed. Quoting a post-suppression figure as the pre-suppression ceiling made
// the threshold look like it was doing work the suppressor was doing.
//
// The honest statement: the threshold separates nothing on its own at the top of
// the range. Measured by ablation, disabling the refill discriminator takes false
// positives from 0 to 3 — exactly ben-11, ben-12 and ben-14 — AND true positives
// from 5 to 6, because mix-02 is currently suppressed by a refill that refilled
// nothing. Three of the twelve true negatives are carried entirely by refill, at
// the cost of one true positive.
//
// That second number is the whole trade, and this comment said "unchanged" for
// nine hours after it stopped being true. The ablation WAS free when written
// (#58); #59/#66 then sized mix-02's ramp against its table, and the suppression
// began costing a detection. docs/design/rules.md was corrected in that same
// commit; this comment, ten files away, was not — and it is the stated
// justification for the threshold below, so it inverted the argument it exists
// to support.
//
// 0.573 remains the figure that matters for the LOWER edge: any threshold above
// it yields zero false positives among the scenarios refill does not explain, and
// 0.60 sits 0.027 above that edge. That margin is thin, and it is a property of
// the corpus rather than of databases — a real nightly purge removing 70% of a
// table exists and would fire. Re-fit against a design partner's traffic; this is
// a Config field for that reason and not a constant anyone should defend.
type Config struct {
	ProportionThreshold float64

	// SizesAreCounts says the caller vouches that the table sizes handed to
	// this evaluation are exact counts rather than estimates.
	//
	// It gates ONE thing: whether a below-threshold all-clear may be reported.
	// A finding needs no permission -- destruction is destruction whatever the
	// denominator -- but SILENCE is a claim about a proportion, and a
	// proportion is only as good as the number underneath it.
	//
	// Measured, and the reason this field exists: a 1000-row table emptied
	// completely, with a denominator of 2000, reports "no finding -- below
	// threshold" and exits 0. Sampling before the window is the documented
	// usage and a stale-high estimate is what it produces, so this is not an
	// operator mistake. Same table, seconds apart: n_live_tup read 1000, then
	// 2000, while pg_class.reltuples read 1000 throughout. A denominator that
	// is 2x high halves every proportion, and 50% sits below a 60% threshold.
	//
	// DEFAULTS TO FALSE, which is the safe direction. An unvouched denominator
	// yields "undecidable", which is loud, rather than "below threshold",
	// which is an all-clear. A caller that knows it counted says so; a caller
	// that says nothing gets the answer that cannot hide a wiped table.
	//
	// This is the simple version, on purpose. The sharper question is whether
	// the denominator's error could change THE VERDICT -- 4 rows of 2000 stays
	// below any threshold even if the size is half that, while 1000 of 2000
	// does not -- and that is a better rule with a parameter attached. It is
	// deliberately deferred until noise shows the blunt version is too blunt.
	// See issue #103.
	SizesAreCounts bool

	// Limits is the customer's own ceiling per relation, as "schema.table" to
	// the most rows they expect to see removed from it in one analysis window.
	//
	// It exists because proportion needs a denominator the stream cannot supply.
	// Measured across twenty captures of real traffic, proportion was not
	// computable on a single one of them without a catalog read. A declared
	// limit needs no denominator at all, because the customer supplied the
	// number -- so it decides a relation Quell has never sized, on the first
	// day, with no learning period in front of it.
	//
	// A limit RAISES and never suppresses. One relation sitting inside its limit
	// is not evidence that a relation without one is fine, and a limit that was
	// never configured is not a limit that held.
	//
	// The unit is the window, not the transaction. A per-transaction ceiling is
	// the one an attacker steps under by splitting the delete.
	//
	// All three ceilings arrive from ONE file: cmd/quell reads
	// {"schema.table": {"deleted": N, "rewritten": N, "copied": N}} and splits
	// it, so the customer writes one line per table and each detector reads
	// only the number that is its own.
	Limits map[string]int

	// CopyLimits is the same idea again, for rows copied INTO a relation: the
	// most a table is expected to receive in one window. A staging table a
	// customer says should never take a bulk load is the one worth watching.
	CopyLimits map[string]int

	// Encrypted carries a content analyser's verdicts into the rule stage,
	// keyed by relation and column. Supplied by the caller from a recorded
	// file, never fetched here: the decision path holds no network connection.
	Encrypted []EncryptedColumn
	Corrupted []CorruptedColumn

	// RewriteLimits is the same idea for the overwrite detector, and a SEPARATE
	// map on purpose.
	//
	// "No more than 500 rows of orders should be deleted in a window" and "no
	// more than 500 should be rewritten" are two different sentences about two
	// different risks, and a table can have very different answers: a ledger
	// nobody edits tolerates zero rewrites and routine archival deletes. One
	// map made the customer state one number and have it mean both.
	RewriteLimits map[string]int

	// Profile is what this database's own traffic taught the deletion
	// detector during its learning period. Nil means none: the window is
	// judged exactly as it was before profiles existed. See Profile.
	Profile *Profile
}

// DefaultConfig is the fitted starting point. See Config.
func DefaultConfig() Config {
	return Config{ProportionThreshold: 0.60}
}

// Evaluate applies the discriminators to one window's features.
//
// Prefer EvaluateWithEnrichment where table sizes were sampled: without them the
// stream cannot distinguish "nothing happened" from "something happened that the
// stream could not witness".
// DetectorBulkDeletion and DetectorBulkOverwrite name the two detectors. They
// are different questions about the same window: what left, and what was
// rewritten in place. Encryption in place deletes nothing, so the first is blind
// to it by construction rather than by oversight.
const (
	DetectorBulkDeletion  = "quell.bulk_deletion"
	DetectorBulkOverwrite = "quell.bulk_overwrite"
	DetectorBulkCopy      = "quell.bulk_copy"
	// DetectorCoverageGap is not a detector of destruction but of blindness:
	// the replication slot is lost or gone, so silence from this source is no
	// longer evidence that nothing happened. Emitted by quell-stream, where the
	// slot is watched; a Finding so that the signal seam, the identity and the
	// board treat it like everything else.
	DetectorCoverageGap = "quell.coverage_gap"
)

func Evaluate(f features.Set, cfg Config) Finding {
	return EvaluateWithEnrichment(f, nil, cfg)
}

// EvaluateWithEnrichment applies the discriminators, and consults sampled table
// sizes for destruction the stream could not witness.
//
// collapses is the unexplained size collapses enrich.Compare found. They are
// checked FIRST and only when the stream is otherwise quiet: a window that
// carries destruction is judged on that destruction, and a window that carries
// none but whose tables shrank anyway is the DDL blind spot.
func EvaluateWithEnrichment(f features.Set, collapses []enrich.Delta, cfg Config) Finding {
	out := Finding{
		Relations:          f.DestroyedRelations,
		RelationsTouched:   f.Relations,
		RowsDeleted:        f.Deletes,
		RelationsTruncated: truncatedRelations(f),
		Proportion:         f.Proportion,
		ProportionKnown:    f.ProportionKnown,
		Severity:           SeverityNone,
	}

	out.ProportionCoverage = f.ProportionCoverage
	out.Tables = f.Destroyed
	out.RulesetVersion, out.FeatureVersion = RulesetVersion, FeatureVersion
	out.Detector = DetectorBulkDeletion

	// Gaps are recorded BEFORE anything else and survive every verdict below.
	//
	// They used to be consulted only when the window carried no destruction at
	// all, which made the whole feature unreachable in production: a window with
	// zero deletes and zero truncates is essentially never what a real database
	// produces. Measured -- appending ONE ordinary one-row delete to the
	// partition-drop scenario made a 6,904-row silent collapse disappear from the
	// report entirely, and the output then asserted "at most 0.2% of any one
	// relation left unaccounted for" when 36.3% of a relation was unaccounted
	// for. The corpus could not see it because that scenario is inserts-only,
	// which is the one stream shape that dodged the gate.
	var gapRows int64
	var gapRelations []string
	for _, c := range collapses {
		if c.Outcome != enrich.UnexplainedCollapse {
			// The parameter is named for collapses, but nothing in the type
			// enforces it. A caller handing over the whole Compare result would
			// otherwise turn every quiet window into a gap of "0 row(s)".
			continue
		}
		out.Gaps = append(out.Gaps, Gap{Relation: c.Relation, Unexplained: c.Unexplained, Reason: c.Reason})
		gapRows += c.Unexplained
		gapRelations = append(gapRelations, c.Relation)
	}
	sort.Slice(out.Gaps, func(i, j int) bool { return out.Gaps[i].Relation < out.Gaps[j].Relation })
	sort.Strings(gapRelations)

	if f.Deletes == 0 && f.Truncates == 0 {
		if len(out.Gaps) > 0 {
			out.Verdict = VerdictObservationWithGap
			out.Severity = SeverityNone
			out.Relations = gapRelations
			out.Explanation = fmt.Sprintf("the stream carried no destruction, but %d row(s) left %d relation(s) with no event to explain them: %v. "+
				"PostgreSQL does not replicate DDL, so a dropped or detached partition looks exactly like this — and so does a quiet night, "+
				"which is why this is reported as a gap in what could be seen rather than as a detection",
				gapRows, len(gapRelations), gapRelations)
			return out
		}
		out.Verdict = VerdictNoDestruction
		out.Explanation = "nothing was destroyed in this window"
		return out
	}

	// Discriminators run and record FIRST, before any threshold, so that a
	// suppressed finding carries the same explanation whatever its size.
	out.Checks = []Check{refillCheck(f), quantisationNote(f), declaredLimitCheck(f, cfg.Limits)}

	// A transaction too large to hold was counted, and the checks that match
	// rows by identity cannot run over what it destroyed. They say so, rather
	// than reading as checks that ran and found nothing (invariant 7).
	if rels := countsOnlyAmong(f, f.DestroyedRelations); len(rels) > 0 {
		out.Checks[0] = Check{Name: out.Checks[0].Name,
			Reason: tooLargeReason("the rows that left cannot be named, so whether they came back cannot be measured, in", rels)}
		out.Checks = append(out.Checks, Check{Name: checkExplainedLater,
			Reason: tooLargeReason("review matches the rows that left against rows that return later, and cannot for", rels)})
	}

	// Suppression requires that EVERY destroyed relation was explained. A
	// window-level average or boolean cannot say which relations were, and a
	// discriminator that vetoes a finding without knowing is defeated by one
	// INSERT into any table at all: measured, 95,000 rows deleted from `orders`
	// beside a truncate-and-reload of a scratch table was reported "suppressed,
	// severity none".
	if suppressors := out.SuppressedBy(); len(suppressors) > 0 && len(f.UnrefilledRelations) == 0 {
		out.Verdict = VerdictSuppressed
		out.Explanation = fmt.Sprintf("%s, and every relation destroyed was repopulated: %v",
			out.Destruction(), suppressors)
		return out
	}

	// A discriminator that matched only partially LOWERS severity, never removes
	// the finding. This is section 8.2's stated non-negotiable, and it was
	// previously unimplemented -- SeverityMedium was declared and never assigned,
	// while the one shipped suppressor removed findings outright on the weakest
	// evidence in the feature set. Weak evidence suppressing a real finding is
	// the worst outcome available.
	partial := len(out.SuppressedBy()) > 0 && len(f.UnrefilledRelations) > 0

	// Proportion is the primary signal, and it is the one a stream cannot supply
	// on its own — it needs a table size, which is a catalog read. Measured on
	// twenty captures of real traffic: not computable on any of them without
	// enrichment. So its absence is a first-class outcome, never a zero.
	// A declared limit decides the window on its own, and decides it WITHOUT a
	// denominator: the customer supplied the number, so no table size is needed
	// and no learning window precedes it. This is the branch that reaches a
	// verdict on a relation Quell has never sized -- which, measured, is most of
	// them.
	//
	// It sits after suppression on purpose. A reload that removes and replaces
	// destroyed nothing, whatever its size, and a limit should not overrule a
	// discriminator that explained the window.
	if breaches := crossedLimits(f, cfg.Limits); len(breaches) > 0 {
		out.Verdict = VerdictFinding
		out.Severity = SeverityHigh
		if partial {
			out.Severity = SeverityMedium
		}
		out.Explanation = fmt.Sprintf("%s, and %s%s", out.Destruction(), describeBreaches(breaches), out.gapSuffix())
		return out
	}

	// The learned profile runs after the declared limits, so a ceiling the
	// customer stated always wins over one the detector inferred, and only over
	// the relations nothing else explained. It SUBTRACTS, like churn: a queue
	// that routinely empties explains itself and nothing beside it.
	unexplainedRels := f.UnrefilledRelations
	var learned map[string]bool
	if cfg.Profile != nil && len(unexplainedRels) > 0 {
		var c Check
		c, learned = profileCheck(cfg.Profile, f, unexplainedRels, cfg.ProportionThreshold)
		out.Checks = append(out.Checks, c)
		if c.Suppresses {
			out.Verdict = VerdictSuppressed
			out.Explanation = cfg.Profile.plainExplanation(f, learned)
			return out
		}
		unexplainedRels = without(unexplainedRels, learned)
	}

	// The window-wide gate does not apply once the profile has narrowed the
	// relations judged: an unsized queue it explained must not make a sized
	// wipe beside it undecidable. unexplainedProportion asks the same question
	// of what is left.
	if !f.ProportionKnown && len(learned) == 0 {
		out.Verdict = VerdictUndecidable
		out.Explanation = fmt.Sprintf("%s, but %.0f%% of the destroyed relations had no known size, so the proportion of each table removed is unknown",
			out.Destruction(), (1-f.ProportionCoverage)*100)
		return out
	}

	// The verdict is judged on destruction NOTHING ACCOUNTED FOR, not on the
	// window's largest proportion.
	//
	// Measured on real captured traffic: a test-data reseed running alongside
	// ordinary session expiry reported "up to 100.0% of a single relation" at
	// severity HIGH. That 100% was the reseed — fully refilled, correctly
	// explained — while the only unexplained destruction in the window was 180
	// expired sessions, 2.3% of their table. The finding took its severity from
	// the relation it had just finished explaining.
	//
	// Three of twenty benign real-traffic runs fired this way, all of them in
	// windows containing a job plus ordinary traffic — which is every window a
	// production database produces.
	unexplained, known, coverage := unexplainedProportion(f, unexplainedRels)
	if !known {
		out.Verdict = VerdictUndecidable
		out.Explanation = fmt.Sprintf("%s, but %.0f%% of the unexplained relations had no known size, so the proportion of each table removed is unknown",
			out.Destruction(), (1-coverage)*100)
		return out
	}
	if unexplained < cfg.ProportionThreshold {
		// Silence needs a denominator somebody vouched for. See Config.
		if !cfg.SizesAreCounts {
			out.Verdict = VerdictUndecidable
			out.Explanation = fmt.Sprintf("%s, at most %.1f%% of any one observed relation left unaccounted for — but the table sizes are estimates nobody vouched for, and an estimate twice the truth halves every proportion. Below a %.0f%% threshold, that is indistinguishable from a table that was emptied%s",
				out.Destruction(), unexplained*100, cfg.ProportionThreshold*100, out.gapSuffix())
			return out
		}
		out.Verdict = VerdictBelowThreshold
		out.Explanation = fmt.Sprintf("%s, at most %.1f%% of any one observed relation left unaccounted for, below the %.0f%% reporting threshold%s",
			out.Destruction(), unexplained*100, cfg.ProportionThreshold*100, out.gapSuffix())
		if len(learned) > 0 {
			out.Explanation += "." + cfg.Profile.learnedNote(f, learned)
		}
		return out
	}

	out.Verdict = VerdictFinding
	if partial {
		out.Severity = SeverityMedium
		out.Explanation = fmt.Sprintf("%s. A reload accounts for some of it, but %d relation(s) were destroyed and never repopulated, up to %.1f%% of one of them: %v",
			out.Destruction(), len(unexplainedRels), unexplained*100, unexplainedRels)
		return out
	}
	out.Severity = SeverityHigh
	out.Explanation = fmt.Sprintf("%s, up to %.1f%% of a single relation, with no benign pattern accounting for it%s",
		out.Destruction(), unexplained*100, out.gapSuffix())
	return out
}

// CheckRefill names the delete-then-refill discriminator in a finding.
const CheckRefill = "delete-then-refill"

// refillCheck is the delete-then-refill discriminator: an ETL reload removes and
// replaces, destruction only removes.
//
// Two shapes, both real and both required. A truncate-and-reload carries no row
// count for the removed side, so no ratio can be formed and RefillAfterTruncate
// is the only available signal. A delete-and-reload does carry one.
func refillCheck(f features.Set) Check {
	c := Check{Name: CheckRefill, Applied: true}

	switch {
	case f.RefillAfterTruncate:
		c.Suppresses = true
		c.Detail = "every truncated relation was repopulated, which is a reload rather than a removal"
	case f.Deletes == 0:
		// Truncate-only with no refill: the ratio cannot be formed, and saying so
		// is not the same as saying the ratio was low.
		c.Applied = false
		c.Reason = "nothing was deleted, so no refill ratio exists; only the truncate path applies"
	case f.RefillRatio >= 0.9:
		c.Suppresses = true
		c.Detail = fmt.Sprintf("removed rows were replaced at a ratio of %.2f, which is a reload", f.RefillRatio)
	default:
		c.Detail = fmt.Sprintf("removed rows were replaced at a ratio of %.2f, too low to account for the removal", f.RefillRatio)
	}
	return c
}

// quantisationNote records batch quantisation WITHOUT suppressing on it.
//
// This is deliberate and it is the finding from issue #47. Quantisation is a
// property of a JOB, and nothing in the pipeline identifies a job within a
// stream: measured, the same batched purge reports modal_share 1.000 alone and
// 0.476 with ordinary concurrent deletes beside it, because the mode stops
// describing the job and starts describing the background. A discriminator that
// suppressed on it would suppress on whatever traffic happened to dominate the
// window.
//
// It is recorded rather than dropped because the value is real evidence for a
// human reading the finding, and because the moment a grouping stage exists this
// becomes a discriminator by deleting one line.
func quantisationNote(f features.Set) Check {
	c := Check{Name: "batch-quantisation", Applied: false,
		Reason: "recorded, not applied: quantisation describes a job, and this window is not known to be one job"}
	if f.DistinctSizes > 0 {
		c.Detail = fmt.Sprintf("modal transaction size %d, %.0f%% of destructive transactions at that size, %d distinct sizes",
			f.ModalSize, f.ModalShare*100, f.DistinctSizes)
	}
	return c
}

// EvaluateOverwrite is the second detector: rows rewritten in place.
//
// It answers a question the deletion detector cannot. Encryption in place
// removes nothing -- every row is still present and every row's contents are
// gone -- so a detector counting removals sees an idle database. This one counts
// rewrites.
//
// THE DISCRIMINATOR IS ROW BREADTH, and it is the whole rule. A migration
// rewrites ONE column across many rows; ben-13-migration-backfill sets
// password_algo on 412,000 rows of identity.users and is ordinary work.
// Encryption rewrites the ROW: several columns of each one. WidestRow separates
// them without an entropy estimate, a model, or anything the write-ahead log
// does not already carry -- the same standard the deletion detector is held to.
//
// It reuses Finding rather than inventing a shape, because a second detector
// that needed a second envelope would be evidence the first one's shape was
// wrong.
// without returns xs minus the members of drop, in order.
func without(xs []string, drop map[string]bool) []string {
	var out []string
	for _, x := range xs {
		if !drop[x] {
			out = append(out, x)
		}
	}
	return out
}

func contains(xs []string, want string) bool {
	for _, x := range xs {
		if x == want {
			return true
		}
	}
	return false
}

func EvaluateOverwrite(f features.Set, cfg Config) Finding {
	out := Finding{
		RulesetVersion: RulesetVersion,
		FeatureVersion: FeatureVersion,
		Detector:       DetectorBulkOverwrite,
		Verdict:        VerdictNoDestruction,
		Severity:       SeverityNone,
		Overwritten:    f.Overwritten,
	}
	if len(f.Overwritten) == 0 {
		out.Checks = []Check{{Name: "declared-limit",
			Reason: "no relation was rewritten in this window"}}
		out.Explanation = "no rows were rewritten in place"
		return out
	}

	// THE CUSTOMER'S CEILING DECIDES, and nothing else does.
	//
	// Volume alone cannot separate a migration from an attack: ben-13 rewrites
	// 412,000 rows of identity.users legitimately, and from this stream it looks
	// exactly like an attacker rewriting 412,000 rows. The earlier attempt to
	// tell them apart by comparing column values needed an old row image
	// PostgreSQL does not send by default, and the scaffolding around that
	// missing fact is where four rounds of defects lived.
	//
	// So a relation nobody declared a ceiling for is UNDECIDABLE. Not silent,
	// which would hide the attack, and not a finding, which would page someone
	// for every nightly job.
	rows := make(map[string]int, len(f.Overwritten))
	for _, o := range f.Overwritten {
		rows[o.Relation] = o.RowsRewritten
	}
	over, undeclared := exceeded(rows, cfg.RewriteLimits)
	// A floor that clears the bar clears it: the identified rows alone crossing
	// the ceiling is sound whatever could not be counted. Under the ceiling on
	// what could be counted is NOT a conclusion when some updates could not be
	// identified -- the real count is unknown, and uncountable is not small.
	var uncountable []string
	for _, o := range f.Overwritten {
		if lim, declared := cfg.RewriteLimits[o.Relation]; declared && o.RowsRewritten <= lim && o.RowsUnidentified > 0 {
			uncountable = append(uncountable, o.Relation)
		}
	}
	var worst, worstRel = 0, ""
	var breachedRels, limitsUsed []string
	for _, b := range over {
		breachedRels = append(breachedRels, b.Relation)
		limitsUsed = append(limitsUsed, fmt.Sprintf("%s=%d", b.Relation, b.Limit))
	}
	if len(over) > 0 {
		worst, worstRel = over[0].Rows-over[0].Limit, over[0].Relation
	}
	sort.Strings(limitsUsed)
	out.DecidingLimits = limitsUsed

	// RELATIONS ARE WHAT PRODUCED THE VERDICT, not everything the window
	// touched. Carrying all of them put tables that stayed within their ceiling
	// -- and tables with no ceiling at all -- into the correlation key and the
	// observed span, so a finding about one table reported the timing of
	// another.
	switch {
	case worstRel != "":
		var breached features.RelationOverwrite
		for _, o := range f.Overwritten {
			if o.Relation == worstRel {
				breached = o
			}
		}
		sort.Strings(breachedRels)
		out.Relations = breachedRels
		// "at least", when it is at least. Used by both the structured evidence
		// and the sentence, so they cannot disagree about the same number.
		atLeast := ""
		if !breached.CountExact {
			atLeast = "at least "
		}
		out.Verdict, out.Severity = VerdictFinding, SeverityHigh
		// PUBLISHED ONLY WHEN IT IS EXACT.
		//
		// It was published unconditionally, so a relation with no known size
		// reported "0% of the table, and we are sure", and a count that is a
		// floor because some updates could not be identified reported its share
		// as measured. A proportion nobody can compute is not zero, and a lower
		// bound is not a measurement.
		//
		// Confidence is unaffected and stays 1: the customer's own ceiling
		// decided this, and no estimate entered into it. The share is context,
		// not the basis.
		// THE PROPORTION IS THE WORST IMPACT, NOT THE WORST BREACH.
		//
		// The sentence leads with the biggest breach, because that is the
		// customer's ceiling most exceeded. The PROPORTION is what a dashboard
		// scores, and it has to be the largest share any breached relation
		// suffered -- otherwise a window that wiped a small table entirely and
		// grazed a huge one published 0.05%, and a total loss rendered as
		// trivial.
		//
		// Only exact, fully sized relations can contribute: a floor is not a
		// measurement, and mixing one in would understate for the same reason.
		// KNOWN ONLY IF EVERYTHING IS KNOWN.
		//
		// Three rounds found three combinations where a summary claimed more
		// than the evidence supported: the leading relation's share standing in
		// for the worst, a floor exceeding the best measurement, and an UNSIZED
		// relation that could be 100% while the global figure read as measured.
		// Each was patched in turn and the next combination appeared.
		//
		// So the rule is total rather than case-by-case. Every breached
		// relation must be exactly counted AND sized for the proportion to be a
		// measurement. One that is not makes the worst impact unknown, because
		// it might be the worst. The per-relation evidence is published in full
		// either way -- a consumer that wants detail reads Overwritten, and is
		// not told a number that is not one.
		exact := true
		for _, o := range f.Overwritten {
			if !contains(breachedRels, o.Relation) {
				continue
			}
			if !o.SizeKnown || !o.CountExact {
				exact = false
				continue
			}
			if o.Share > out.Proportion {
				out.Proportion = o.Share
			}
		}
		if exact {
			out.ProportionKnown = true
		} else {
			out.Proportion = 0
		}

		// Coverage in ONE unit. It divided distinct rows by update events,
		// which are not the same thing and cannot be a ratio: an unidentified
		// update cannot be resolved to a row, so no honest denominator exists.
		// What is knowable is whether the count is exact.
		if breached.CountExact {
			out.ProportionCoverage = 1
		}
		// The check's Detail is the STRUCTURED evidence — what the platform
		// stores and shows — so it hedges wherever the sentence does. It said
		// "rewrote 1 rows" beside an explanation saying "at least 1", which is
		// the same claim published twice with two different confidences.
		detail := fmt.Sprintf("%s rewrote %s%d rows against a declared ceiling of %d",
			worstRel, atLeast, breached.RowsRewritten, breached.RowsRewritten-worst)
		if !breached.CountExact {
			detail += fmt.Sprintf("; %d further update(s) could not be identified to a row",
				breached.RowsUnidentified)
		}
		out.Checks = []Check{{Name: "declared-limit", Applied: true, Raises: true, Detail: detail}}
		out.Explanation = fmt.Sprintf(
			"%s had %s%d rows rewritten in place against a declared limit of %d, with nothing deleted",
			worstRel, atLeast, breached.RowsRewritten, breached.RowsRewritten-worst)
		if !breached.CountExact {
			out.Explanation += fmt.Sprintf(
				". A further %d update(s) could not be identified to a row, so the count and "+
					"the %.1f%% share are lower bounds",
				breached.RowsUnidentified, breached.Share*100)
		}
		// Every relation that crossed its ceiling is named. One was reported
		// and the rest were silent, so a table rewritten in full could go
		// unmentioned because another had a bigger raw excess.
		if len(breachedRels) > 1 {
			others := make([]string, 0, len(breachedRels)-1)
			for _, rel := range breachedRels {
				if rel == worstRel {
					continue
				}
				for _, o := range f.Overwritten {
					if o.Relation != rel {
						continue
					}
					// Rows always; a share only when it is a measurement. It
					// printed 0.1% for a floor and 0.0% for a relation with no
					// known size, both of which read as "barely anything".
					switch {
					case o.SizeKnown && o.CountExact:
						others = append(others, fmt.Sprintf("%s (%d rows, %.1f%%)",
							rel, o.RowsRewritten, o.Share*100))
					case !o.CountExact:
						others = append(others, fmt.Sprintf("%s (at least %d rows, share unknown)",
							rel, o.RowsRewritten))
					default:
						others = append(others, fmt.Sprintf("%s (%d rows, table size unknown)",
							rel, o.RowsRewritten))
					}
				}
			}
			out.Explanation += fmt.Sprintf(". Also past their limits: %s", strings.Join(others, ", "))
		}
		if len(undeclared) > 0 {
			out.Explanation += fmt.Sprintf(". %v were also rewritten and have no declared limit",
				undeclared)
		}
	case len(undeclared) > 0 || len(uncountable) > 0:
		unsure := append(append([]string{}, undeclared...), uncountable...)
		sort.Strings(unsure)
		out.Relations = unsure
		out.Verdict = VerdictUndecidable
		var why []string
		if len(undeclared) > 0 {
			why = append(why, fmt.Sprintf("no rewrite limit is declared for %v", undeclared))
		}
		if len(uncountable) > 0 {
			why = append(why, fmt.Sprintf("%v had updates whose row could not be identified, "+
				"so how many rows were rewritten is unknown rather than small", uncountable))
		}
		out.Checks = []Check{{Name: "declared-limit", Reason: strings.Join(why, "; ")}}
		out.Explanation = "rows were rewritten in place, but " + strings.Join(why, "; ")
	default:
		out.Verdict = VerdictBelowThreshold
		out.Checks = []Check{{Name: "declared-limit", Applied: true,
			Detail: "every relation rewritten stayed within the limit declared for it"}}
		out.Explanation = "rows were rewritten in place, all within their declared limits"
	}

	var rewritten []string
	for _, o := range f.Overwritten {
		rewritten = append(rewritten, o.Relation)
	}
	if rels := countsOnlyAmong(f, rewritten); len(rels) > 0 {
		out.Checks = append(out.Checks, Check{Name: checkRowIdentity,
			Reason: tooLargeReason("updates were counted, not identified to a row, so rows rewritten is a floor, in", rels)})
	}

	// CONTENT ANALYSIS RAISES, AND ONLY RAISES. It runs after the ceiling
	// logic and can turn any verdict above into a finding; it can never turn a
	// finding into silence. An analyser saying "not encrypted" is not evidence
	// that a window is fine -- overwriting every row with a single word
	// destroys a database and is correctly not encryption -- so a "no" here
	// changes nothing at all.
	//
	// This is what lets the detector work on the first day, for a customer who
	// has declared no ceiling: a legitimate migration writes readable values
	// and an attacker writes ciphertext, which is the one thing that separates
	// them and the one thing volume never could.
	if enc := encryptedAmong(cfg.Encrypted, f.Overwritten); len(enc) > 0 {
		out.Encrypted = enc
		out.Verdict, out.Severity = VerdictFinding, SeverityHigh
		rels := make([]string, 0, len(enc))
		for _, e := range enc {
			if !contains(rels, e.Relation) {
				rels = append(rels, e.Relation)
			}
		}
		for _, r := range out.Relations {
			if !contains(rels, r) {
				rels = append(rels, r)
			}
		}
		sort.Strings(rels)
		out.Relations = rels
		out.Checks = append(out.Checks, Check{
			Name: "content-analysis", Applied: true, Raises: true,
			Detail: describeEncrypted(enc),
		})
		out.Explanation = describeEncrypted(enc) + ". " + out.Explanation
	}
	return out
}

// encryptedAmong keeps the verdicts that describe a relation this window
// actually rewrote. A verdict about some other relation is not evidence about
// this one, and carrying it would put a table the window never touched into
// the finding's relations and its correlation key.
func encryptedAmong(verdicts []EncryptedColumn, rewritten []features.RelationOverwrite) []EncryptedColumn {
	if len(verdicts) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(rewritten))
	for _, o := range rewritten {
		seen[o.Relation] = true
	}
	out := make([]EncryptedColumn, 0, len(verdicts))
	for _, v := range verdicts {
		if seen[v.Relation] {
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Relation != out[j].Relation {
			return out[i].Relation < out[j].Relation
		}
		return out[i].Column < out[j].Column
	})
	if len(out) == 0 {
		return nil
	}
	return out
}

// describeEncrypted is the sentence a finding leads with when an analyser found
// ciphertext. It hedges where the evidence hedges: a sampled verdict says
// encryption is PRESENT, never that every row carries it.
func describeEncrypted(enc []EncryptedColumn) string {
	parts := make([]string, 0, len(enc))
	sampled := false
	for _, e := range enc {
		parts = append(parts, fmt.Sprintf("%s.%s", e.Relation, e.Column))
		sampled = sampled || e.Sampled
	}
	what := "the values now held by " + strings.Join(parts, ", ") + " are encrypted"
	if sampled {
		what = "encrypted values were found among those now held by " + strings.Join(parts, ", ")
	}
	return what + ", which a legitimate rewrite does not produce"
}

// EvaluateCopy is the third detector: rows copied INTO a relation.
//
// The narrowest claim of the three, and the framing matters more than the code.
// Quell cannot see a SELECT -- the write-ahead log carries writes, so reading a
// table leaves no trace. What it sees is the COPY LANDING: a staging table
// filling in one transaction, which is the step that has to happen before bulk
// data leaves a database.
//
// So the finding says rows were copied into a table that should not receive
// them. It does not say data was exfiltrated, and it must not: that would be
// the overclaim this project keeps having to correct.
//
// Same mechanism as the other two -- the customer names a table and a ceiling.
// A bulk load into a table nobody declared is not a finding, because an ETL
// reload is exactly that shape and is ordinary work.
func EvaluateCopy(f features.Set, cfg Config) Finding {
	out := Finding{
		RulesetVersion: RulesetVersion,
		FeatureVersion: FeatureVersion,
		Detector:       DetectorBulkCopy,
		Verdict:        VerdictNoDestruction,
		Severity:       SeverityNone,
	}
	if len(f.Copied) == 0 {
		out.Checks = []Check{{Name: "declared-copy-limit",
			Reason: "nothing was copied into any relation in this window"}}
		out.Explanation = "no rows were copied into any relation"
		return out
	}

	rows := make(map[string]int, len(f.Copied))
	for _, c := range f.Copied {
		rows[c.Relation] = c.RowsInserted
	}
	over, undeclared := exceeded(rows, cfg.CopyLimits)
	declaredAny := len(undeclared) < len(rows)
	var worst, worstRel = 0, ""
	var breached, limitsUsed []string
	for _, b := range over {
		breached = append(breached, b.Relation)
		limitsUsed = append(limitsUsed, fmt.Sprintf("%s=%d", b.Relation, b.Limit))
	}
	if len(over) > 0 {
		worst, worstRel = over[0].Rows-over[0].Limit, over[0].Relation
	}
	sort.Strings(limitsUsed)
	sort.Strings(breached)
	out.DecidingLimits = limitsUsed

	switch {
	case worstRel != "":
		var b features.RelationCopy
		for _, c := range f.Copied {
			if c.Relation == worstRel {
				b = c
			}
		}
		out.Relations = breached
		out.Verdict, out.Severity = VerdictFinding, SeverityHigh
		out.ProportionCoverage = 1
		out.Checks = []Check{{Name: "declared-copy-limit", Applied: true, Raises: true,
			Detail: fmt.Sprintf("%s received %d rows in %d transaction(s) against a declared "+
				"ceiling of %d", worstRel, b.RowsInserted, b.Transactions, b.RowsInserted-worst)}}
		out.Explanation = fmt.Sprintf(
			"%d rows were copied into %s in %d transaction(s), against a declared limit of %d. "+
				"The stream shows the copy land, not the read that filled it",
			b.RowsInserted, worstRel, b.Transactions, b.RowsInserted-worst)
	case !declaredAny:
		out.Checks = []Check{{Name: "declared-copy-limit",
			Reason: "no copy limit is declared for any relation that received rows"}}
		out.Explanation = "rows were copied into relations with no declared copy limit"
	default:
		out.Checks = []Check{{Name: "declared-copy-limit", Applied: true,
			Detail: "every relation that received rows stayed within its declared limit"}}
		out.Explanation = "rows were copied in, all within their declared limits"
	}
	return out
}

// Package features computes a description of what a set of committed
// transactions did.
//
// It deliberately contains no thresholds, no rules and no verdicts. The purpose
// at this stage is to answer whether the corpus's hard pairs differ at all, and
// on which measure — an analysis, not a detector. Choosing thresholds before
// seeing the distributions is how the prototype arrived at a hardcoded fifty.
//
// Every feature here is computed from envelopes alone. Nothing consults a
// catalog, a clock or a network, so a feature set is a pure function of the
// evidence and replays identically.
package features

import (
	"sort"
	"strconv"
	"strings"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// Set is what a run of transactions looked like.
type Set struct {
	Transactions int `json:"transactions"`

	// Proportion is the largest share of any single relation removed, over the
	// window of transactions supplied.
	//
	// The denominator is history-free — a table size is a catalog read — but
	// the numerator is not: the same nightly job measured over ten nights
	// reports ten times what it reports over one. A proportion is a statement
	// about a window, and comparing two of them is only meaningful when the
	// windows match.
	//
	// The design calls this the primary signal and the ledger's own builder
	// records table sizes for it, and it was nonetheless absent from the first
	// feature set — which made a documented conclusion false. It needs a table
	// size, which is a catalog read rather than a learned baseline, so unlike
	// every history-dependent feature it is available on a source's first day.
	Proportion float64 `json:"proportion"`

	// ProportionKnown is true only when EVERY destroyed relation had a known
	// size. It previously meant "any", which is a different and much weaker
	// claim: deleting one row of a sized relation and five thousand rows of an
	// unsized one reported 0.001 as confident. That is the inversion this field
	// exists to prevent, one level up.
	ProportionKnown bool `json:"proportion_known"`

	// ProportionClamped is true when a relation's deletions exceeded its declared
	// size, so the reported proportion of 1 is a ceiling rather than a
	// measurement.
	//
	// A reseed that cycles four times deletes 4x its table and reports exactly
	// what a single total deletion reports. The 4x IS the discriminating fact,
	// and clamping erased it silently: measured, all three of
	// ben-14-test-data-reseed's relations are clamped today. CLAUDE.md records
	// clamping as how an impossibility "showed up as a perfectly ordinary total
	// loss" one level down (#59); this is the same shape one level up.
	ProportionClamped bool `json:"proportion_clamped"`

	// ProportionCoverage is the share of destroyed relations whose size was
	// known, so a consumer can tell "all denominators resolved" from "some".
	// A proportion computed over half the relations is not wrong, but it is a
	// statement about half the relations.
	ProportionCoverage float64 `json:"proportion_coverage"`

	Deletes int `json:"deletes"`
	Inserts int `json:"inserts"`
	Updates int `json:"updates"`

	// Overwritten is the second detector's per-relation evidence. Empty is a
	// real answer: this window rewrote nothing.
	Overwritten []RelationOverwrite `json:"overwritten,omitempty"`

	// Copied is the third detector's per-relation evidence: rows inserted, and
	// how many transactions carried them.
	Copied    []RelationCopy `json:"copied,omitempty"`
	Truncates int            `json:"truncates"`

	// DestructiveShare is deletes and truncates over all changes. A migration
	// backfill is entirely updates, and a feature that sums all operations
	// would treat it as though it had removed something.
	DestructiveShare float64 `json:"destructive_share"`

	Relations []string `json:"relations"`

	// Destroyed is the per-relation breakdown, which is what a finding reports.
	//
	// Aggregates over a window are how a finding ends up making claims that are
	// simply wrong: summing deleted rows with truncated relations produced "4
	// rows removed" for four relations holding 8,580, and a single window-level
	// proportion says nothing about which table it belongs to. The design's
	// Finding schema (§6.6) specifies a per-table array for this reason and the
	// first implementation shipped without one.
	Destroyed []RelationDestruction `json:"destroyed"`

	// DestroyedRelations is the relations that actually lost rows, as opposed to
	// Relations, which is every relation the window touched at all. A finding
	// that reports the second as the first names the attacker's own ransom-note
	// table as a victim, and inflates every "N relations" count it prints.
	DestroyedRelations []string `json:"destroyed_relations"`

	// UnrefilledRelations is the destroyed relations that were NOT repopulated.
	// A suppressor must consult this rather than a window-level average: without
	// it, a reload of ANY table vouches for destruction of every other.
	UnrefilledRelations []string `json:"unrefilled_relations"`

	RelationSet  string `json:"relation_set"`
	RelationsHit int    `json:"relations_hit"`

	// Quantisation. A batched maintenance job commits transactions of one size
	// repeatedly with a single partial remainder; an ad-hoc deletion commits
	// one transaction of an arbitrary count.
	ModalSize int `json:"modal_size"`

	// MaxDestructive is the largest number of destructive changes in any one
	// transaction.
	//
	// A ceiling has to be compared against the largest thing, not the average
	// one. Comparing a mean let a single ten-thousand-row transaction hide
	// among nine hundred one-row transactions and pass a ceiling of twenty.
	MaxDestructive int     `json:"max_destructive_transaction"`
	ModalShare     float64 `json:"modal_share"`
	DistinctSizes  int     `json:"distinct_sizes"`

	// CompositeKeys records that at least one relation the window touched was
	// keyed on more than one column.
	//
	// Without it, a composite key reported exactly what a UUID key reports — no
	// usable numeric key, extent and density zero — and those zeros were
	// documented as meaning "the keys carry no order". For a composite key they
	// mean the opposite: the keys may be perfectly ordered and this code cannot
	// say which column orders them. Composite keys are the norm on partitioned
	// and multi-tenant tables, so conflating the two was a live misreading, not
	// a hypothetical one.
	//
	// It stays a window-level OR because "at least one" cannot be diluted by
	// company: adding relations can only make it true, never false. That is the
	// property the two key-shape numbers below did NOT have, which is what #54
	// was about.
	CompositeKeys bool `json:"composite_keys"`

	// Key shape. Whether a relation's keys carry usable order is a property of
	// THAT RELATION, so the measurement lives per relation in Destroyed[] and
	// these three fields are an aggregate over it.
	//
	// It was previously a single window-level AND — `sawNumeric &&
	// !sawNonNumeric && !sawComposite` — so one UUID or composite key anywhere
	// in the stream disabled both numbers for every relation in it, including
	// perfectly numeric ones. Measured (#54): the same purge over a numeric-keyed
	// relation computes an extent of 0.283 alone and nothing at all once a
	// UUID-keyed relation is deleted from in the same window. Every real database
	// has a UUID or composite key somewhere, so that condition was the default
	// rather than an edge case.
	//
	// AGGREGATION, stated because an undocumented one is how `proportion` ended
	// up describing the wrong relation: PrefixExtent and KeyDensity are the
	// shape of ONE relation — the relation whose deleted keys reach FURTHEST
	// into its own key space, ties broken by relation name so the choice is
	// deterministic. KeyShapeRelation names it.
	//
	// The maximum, for the same reason `proportion` takes a maximum: a mean lets
	// a low-extent purge of one relation dilute a total deletion of another, and
	// this package has twice found that exact dilution to be a defect. And BOTH
	// numbers come from that ONE relation rather than each being maximised
	// separately, so the report can never pair one table's extent with another
	// table's density.
	KeyShapeRelation string  `json:"key_shape_relation,omitempty"`
	PrefixExtent     float64 `json:"prefix_extent"`
	KeyDensity       float64 `json:"key_density"`

	// KeyShapeKnown is true only when EVERY relation that lost rows to a DELETE
	// had a measurable key shape, and KeyShapeCoverage is the share that did.
	// Same pattern, and the same reasoning, as ProportionKnown/Coverage.
	//
	// The denominator is relations that lost rows to a DELETE, not every
	// destroyed relation. A TRUNCATE carries no keys, so key shape is not a
	// question that can be asked of it; counting truncated relations against the
	// coverage would permanently cap every ETL reload below 1 for a reason that
	// says nothing about the keys. §8.2.2 records what happened the last time
	// "destroyed" and "deleted" shared one predicate.
	//
	// A consumer may use these numbers when coverage is above zero — unlike
	// proportion, which requires full coverage. The two cases are not
	// symmetrical: an unresolved denominator is a missing catalog read and can be
	// fixed, whereas a UUID key is permanently unmeasurable, so requiring full
	// coverage would switch the feature off forever on any real database. The
	// price is that the value can UNDERSTATE — a relation whose keys carry no
	// order might have been destroyed more thoroughly and there is no way to see
	// it — and KeyShapeCoverage is what makes that understatement visible.
	KeyShapeKnown    bool    `json:"key_shape_known"`
	KeyShapeCoverage float64 `json:"key_shape_coverage"`

	// RefillRatio is how much of what was DELETED came back, per relation. A
	// true ratio: a handful of decoy rows scores near zero against a large
	// deletion.
	RefillRatio float64 `json:"refill_ratio"`

	// RefillAfterTruncate is presence, not a ratio, and is separate for that
	// reason.
	//
	// A truncate carries no row count, so there is no denominator and no honest
	// ratio to compute. Folding it into RefillRatio made three single-row
	// decoy inserts score identically to a five-thousand-row reload, while the
	// field's own comment still promised that decoys could not fake it. Keeping
	// it separate makes the weakness visible instead of hiding it inside a
	// number that looks stronger than it is.
	//
	// It is evadable by one row per relation. Weigh it accordingly.
	RefillAfterTruncate bool `json:"refill_after_truncate"`

	// ExtentObserved records whether EVERY relation that was deleted from had
	// its key space seen through something other than a deletion.
	//
	// It was previously a single flag set by any non-delete anywhere in the
	// run, so one insert into an unrelated table made it true while the deleted
	// relations remained unobserved. It exists to stop a consumer trusting a
	// prefix extent of 1.0 that is an artefact of only ever having seen
	// deletions, and in that form it did the opposite.
	//
	// Prefix extent compares the highest deleted key against the highest key
	// known for the relation, and when a job only ever deletes, those are the
	// same number — so a purge that removes an old contiguous block reports an
	// extent of one, exactly like a total deletion. The assumption is that the
	// relation's extent is observable, and it is not always true.
	ExtentObserved bool `json:"extent_observed"`

	// Cadence. Assumption: a scheduled job recurs, so it appears on several
	// days. A one-off migration does not, and must not be penalised for it.
	DistinctDays int     `json:"distinct_days"`
	SpanSeconds  float64 `json:"span_seconds"`
	MedianGap    float64 `json:"median_gap_seconds"`

	// CountsOnlyRelations are the relations a counts-only transaction changed
	// in this window (evidence.CountsOnly): their rows are counted, and which
	// rows they were is not known. Every feature that needs a row's identity
	// withholds its claim about them, in the direction that cannot hide
	// destruction -- they are never refilled, never churned, their key shape
	// is unknown and their updates cannot be counted by row -- and the rules
	// say which checks that kept from running. Empty for every window without
	// such a transaction, which is every window before it existed.
	CountsOnlyRelations []string `json:"counts_only_relations,omitempty"`
}

// RelationDestruction is what happened to one relation.
// RelationOverwrite is what one window REWROTE in one relation.
//
// The second detector's evidence, and a different question from
// RelationDestruction. Encryption in place deletes nothing: every row is still
// there and every row's contents are gone, so a detector counting removals sees
// an idle database.
//
// DELIBERATELY THIN, and it did not start that way. An earlier version compared
// old and new column values to tell a migration from a rewrite. Four review
// rounds found sixteen defects and nearly all were in that machinery, because
// the fact it rested on is usually absent: PostgreSQL sends an old row image
// only under REPLICA IDENTITY FULL. Every layer built around that missing fact
// produced the next round's bugs.
//
// So this asks what the deletion detector asks, and the customer's declared
// ceiling answers it. What is lost is separating a migration from an attack
// WITHOUT configuration, which was never reliably possible from this stream.
type RelationOverwrite struct {
	Relation string `json:"relation"`

	// RowsRewritten counts DISTINCT ROW IDENTITIES updated, not update events.
	//
	// Counting events reported one row updated nine hundred times as nine
	// hundred rows -- 90% of a thousand-row table, a HIGH finding on the most
	// ordinary thing an OLTP database does. A row rewritten twice is one row.
	//
	// It is a FLOOR when RowsUnidentified is non-zero: what could be counted.
	RowsRewritten int `json:"rows_rewritten"`

	// RowsUnidentified counts updates whose row could not be identified.
	//
	// Not folded into RowsRewritten, because an unidentifiable update is not a
	// distinct row -- it is a row we cannot name, and the same row hit nine
	// hundred times is indistinguishable from nine hundred rows. Counting them
	// as rows put the hot-row defect straight back on any table without a
	// usable key, which is precisely the table most likely to be running
	// REPLICA IDENTITY FULL or NOTHING.
	RowsUnidentified int `json:"rows_unidentified"`

	// TableSize and SizeKnown carry the same three-state discipline as the
	// deletion path: absent is not zero.
	TableSize int  `json:"table_size,omitempty"`
	SizeKnown bool `json:"size_known"`

	// CountExact says every update in this relation could be identified, so
	// RowsRewritten and Share are measurements rather than lower bounds.
	//
	// Published because the derived numbers are indistinguishable without it. A
	// thousand-row table rewritten whole, with one usable key among the
	// updates, produced "1 rows rewritten" and a share of 0.001 -- 0.1% for a
	// table that lost all of it. RowsUnidentified was in the evidence and every
	// number computed from it ignored it.
	CountExact bool `json:"count_exact"`

	// Share is RowsRewritten over TableSize, zero when SizeKnown is false. A
	// LOWER BOUND when CountExact is false. Reported as evidence; the declared
	// limit is what decides.
	Share float64 `json:"share"`
}

// RelationCopy is what one window COPIED INTO one relation.
//
// The third detector's evidence, and the narrowest claim of the three. Quell
// cannot see a SELECT: the write-ahead log carries writes, so reading a table
// leaves no trace in it. What it can see is the COPY LANDING -- a staging table
// filling in one transaction, which is the step that has to happen before bulk
// data leaves a database.
//
// Saying more than that would be the overclaim this project keeps having to
// correct. "Rows were copied into a table that should not receive them" is
// true and useful. "Data was exfiltrated" is not something this stream can
// support.
type RelationCopy struct {
	Relation string `json:"relation"`

	// RowsInserted counts INSERT changes into this relation. Not deduplicated
	// by identity: an insert creates a row, so two inserts are two rows, and
	// the hot-row problem the rewrite detector has does not exist here.
	RowsInserted int `json:"rows_inserted"`

	// Transactions is how many committed transactions carried them. One
	// transaction carrying the whole copy is the staging signature; a trickle
	// across hundreds is ordinary application traffic.
	Transactions int `json:"transactions"`
}

type RelationDestruction struct {
	Relation string `json:"relation"`

	RowsDeleted int  `json:"rows_deleted"`
	Truncated   bool `json:"truncated"`

	// RowsChurned is how many of RowsDeleted removed a row THIS SAME WINDOW
	// inserted, counted in order so the insert genuinely preceded the delete.
	//
	// It is the mirror of refill and a different question: refill asks whether
	// what left came back, churn asks whether what left had only just arrived.
	// A job cycling its own data answers the second and not the first, which is
	// why no bar on refill can recognise one. Measured:
	//
	//	ben-14-test-data-reseed   684 of 912 -- a reseed cycling its own rows
	//	mix-02-gradual-onset        0 of 383 -- an attack on rows that pre-existed
	//
	// It does NOT suppress anything. It is subtracted from the destruction a
	// verdict is judged on, because destroying rows you created in the same
	// breath is not destruction of stored data. Suppression would be a veto;
	// this is arithmetic, and it needs no fitted threshold to work.
	RowsChurned int `json:"rows_churned,omitempty"`

	// TableSize is the denominator, and SizeKnown says whether there was one. A
	// zero size with SizeKnown false is an unresolved denominator, not an empty
	// table, and the two must never be collapsed: a stream carries no catalog, so
	// the unresolved case is the common one.
	TableSize int  `json:"table_size"`
	SizeKnown bool `json:"size_known"`

	// Clamped is true when the deletions exceeded the declared size, so
	// Proportion is a ceiling of 1 rather than a measurement. A four-cycle reseed
	// removes 4x its table and would otherwise be indistinguishable from a single
	// total deletion.
	Clamped bool `json:"clamped,omitempty"`

	// Proportion is meaningful only when SizeKnown. A truncate removes every row
	// but carries no count, so its proportion is 1 when the size is known and
	// undefined otherwise.
	Proportion float64 `json:"proportion"`

	// Refilled reports whether this relation was repopulated after its own
	// destruction. Per-relation, because a reload of one relation says nothing
	// about another — a window-level answer let a decoy INSERT veto a finding.
	Refilled bool `json:"refilled"`

	// KeysNumeric is whether EVERY key seen for this relation was a single
	// numeric column, and KeysComposite whether any was keyed on more than one.
	// The three states are distinct and must stay so: numeric, composite, and
	// single-column-but-unordered are three different reasons a key-shape
	// number does or does not exist.
	KeysNumeric   bool `json:"keys_numeric"`
	KeysComposite bool `json:"keys_composite"`

	// KeysUnkeyed is whether this relation has no key of its own and is
	// identified by its whole row (REPLICA IDENTITY FULL). It is a FOURTH
	// state, not a flavour of composite: a composite key is a deliberate choice
	// of several columns, while this is the absence of any choice at all, and
	// they license different conclusions. Before #106 the second was reported
	// as the first, on the live path only, because the authored corpus contains
	// no FULL-identity relation and could not exhibit the difference.
	KeysUnkeyed bool `json:"keys_unkeyed,omitempty"`

	// ExtentObserved is whether this relation's key space was seen through
	// something other than a deletion. Prefix extent compares the highest
	// deleted key against the highest key known for the relation, so when a job
	// only ever deletes those are the same number and an extent of 1 is an
	// artefact of never having looked.
	ExtentObserved bool `json:"extent_observed"`

	// KeyShapeKnown says whether PrefixExtent and KeyDensity below are evidence.
	// When it is false they are ZERO AND MEANINGLESS, exactly as TableSize is
	// when SizeKnown is false, and the two must never be collapsed: zero extent
	// is the answer this design gives to destruction, so scoring an absent
	// measurement as zero reports routine work as an attack.
	KeyShapeKnown bool `json:"key_shape_known"`

	// PrefixExtent is the highest deleted key as a fraction of the highest key
	// this relation is known to reach. KeyDensity is the deleted rows over the
	// span of deleted keys. Meaningful only when KeyShapeKnown.
	PrefixExtent float64 `json:"prefix_extent"`
	KeyDensity   float64 `json:"key_density"`
}

// Compute derives the feature set from committed transactions.
//
// tables carries known row counts keyed "schema.table", and may be nil. A row
// count without a denominator is not a signal, so proportion is reported as
// unavailable rather than as zero when the denominator is missing.
func Compute(envelopes []evidence.Envelope, tables map[string]int) Set {
	var s Set
	s.Transactions = len(envelopes)
	if len(envelopes) == 0 {
		return s
	}

	// Order-dependent features are computed in COMMIT order, never in delivery
	// order. "Delete then refill" is a claim about order, so it needs one — but
	// this package's contract is that a feature set is a pure function of the
	// evidence and replays identically however the envelopes arrive. Reading
	// slice position would satisfy the first and break the second, which is the
	// same defect that once made `span` report a negative value on a shuffled
	// replay. The package's own permutation test catches it, and did.
	envelopes = evidence.SortedByCommit(envelopes)

	relations := map[string]struct{}{}
	days := map[string]struct{}{}
	deletedPerRelation := map[string]int{}
	insertedPerRelation := map[string]int{}
	insertTxns := map[string]map[string]struct{}{}
	truncatedPerRelation := map[string]bool{}

	// Inserts counted only from a relation's FIRST destructive change onward.
	// "Delete then refill" is a claim about ORDER, and dividing window totals
	// made it order-blind: insert traffic that happened hours BEFORE an attack
	// counted as refilling it.
	destroyedYet := map[string]bool{}
	insertedAfterDestruction := map[string]int{}

	// Refill is measured by IDENTITY, not by counting rows.
	//
	// deletedKeys is what left; refilledKeys is the subset of it that came back
	// AND HAS NOT SINCE LEFT AGAIN.
	// Counting inserts instead answers a different question -- "did anything at
	// all get inserted here afterwards" -- and a destroyed relation on a
	// database that is still taking orders answers yes. Measured on
	// mix-02-gradual-onset: 383 rows deleted from keys 1-3342, 357 rows
	// inserted at keys 500000-500478, ratio 0.932, and a 95.8% destruction
	// SUPPRESSED as a reload. Not one deleted key came back. An attacker
	// deleting during business hours got suppression for free, from traffic
	// they neither controlled nor needed to generate.
	// The second detector's accumulators. Per relation: how many UPDATEs, how
	// many of them changed a value, which columns changed at all, and the most
	// columns changed in one row.
	rewrittenKeys := map[string]map[string]struct{}{}
	unidentifiedRewrites := map[string]int{}

	deletedKeys := map[string]map[string]struct{}{}
	refilledKeys := map[string]map[string]struct{}{}

	// The key columns each relation was seen deleted by, so an INSERT that
	// carries no key of its own can still be identified by projecting its row
	// onto them.
	keyColumns := map[string][]string{}

	// CHURN: rows this window created and then removed itself.
	//
	// The mirror of refill, and a different question. Refill asks whether what
	// left came back; churn asks whether what left had only just arrived. A
	// test-data reseed answers the second and not the first, which is why no
	// bar on refill can recognise one.
	//
	// Measured, walking each window in order:
	//   ben-14-test-data-reseed   684 of 912 deletions remove rows this window
	//                             inserted -- a job cycling its own data
	//   mix-02-gradual-onset        0 of 383 -- an attack on rows that
	//                             pre-existed the window
	//
	// insertedKeys is what the window has created SO FAR, so a delete only
	// counts as churn when the insert genuinely preceded it. Order is the whole
	// content of the measure: insert-then-delete is a job tidying up after
	// itself, delete-then-insert is a reload, and the two are opposite claims.
	insertedKeys := map[string]map[string]struct{}{}
	// churnCount is a COUNT of events, not a set of identities.
	//
	// As a set, a row created and destroyed twice in one window counted once,
	// so churn under-reported and the stored-data figure derived from it
	// over-reported. Churn is a thing that HAPPENS to a row, and the same row
	// can have it happen to it more than once.
	churnCount := map[string]int{}

	// Key extremes, per relation, so extent is measured against the relation's
	// own key space rather than a global one.
	minKey := map[string]int64{}
	maxKey := map[string]int64{}
	maxSeen := map[string]int64{}
	nonDeleteKeys := map[string]struct{}{}

	// Which key shapes each relation was seen with, PER RELATION. Held as three
	// separate maps rather than one verdict because the three cases have three
	// different consequences, and because a window-level AND over them is the
	// defect #54 records: one UUID-keyed relation used to disable key shape for
	// every numeric-keyed relation beside it.
	sawNumeric := map[string]bool{}
	sawNonNumeric := map[string]bool{}
	sawComposite := map[string]bool{}

	// A relation whose identity is the whole row, because it has no key of its
	// own. Held apart from sawComposite so the two cannot be confused, which is
	// the entire content of #106.
	sawUnkeyed := map[string]bool{}

	var sizes []int
	var changes int

	// Relations some transaction in this window was counted in rather than
	// held; see Set.CountsOnlyRelations.
	countsOnly := map[string]bool{}

	for _, e := range envelopes {
		destructiveHere := 0
		if co := e.CountsOnly; co != nil {
			destructiveHere = countOnly(&s, co, e.TransactionRef, countsOnly,
				relations, deletedPerRelation, insertedPerRelation, insertTxns,
				truncatedPerRelation, destroyedYet, insertedAfterDestruction, refilledKeys,
				unidentifiedRewrites)
			changes += co.Changes
		}
		for _, c := range e.Changes {
			changes++
			rel := c.Schema + "." + c.Table
			relations[rel] = struct{}{}

			switch c.Operation {
			case evidence.OpDelete:
				s.Deletes++
				destructiveHere++
				deletedPerRelation[rel]++
				destroyedYet[rel] = true
				if id, ok := identify(c.Key); ok {
					if deletedKeys[rel] == nil {
						deletedKeys[rel] = map[string]struct{}{}
					}
					deletedKeys[rel][id] = struct{}{}
					if _, seen := keyColumns[rel]; !seen {
						keyColumns[rel] = columnsOf(c.Key)
					}
					// A ROW THAT LEFT AGAIN IS NOT REFILLED.
					//
					// refilledKeys recorded that an identity came back and
					// never recorded that it left, so DELETE -> INSERT ->
					// DELETE read as a complete reload and SUPPRESSED the
					// finding -- while the row was, in fact, gone. That is a
					// deletion an attacker can perform in full view: delete,
					// put one row back, delete it again, and the window
					// explains itself. Suppression must be revocable by the
					// same evidence that would have granted it.
					if refilledKeys[rel] != nil {
						delete(refilledKeys[rel], id)
					}
					// Churn is per removal, and a row must be created again
					// before its destruction can be called churn again.
					if _, created := insertedKeys[rel][id]; created {
						churnCount[rel]++
						delete(insertedKeys[rel], id)
						// A row put back and then removed is not standing
						// refill evidence either. Guarded rather than
						// decremented blindly: an insert BEFORE any
						// destruction was never counted, so its later delete
						// must not take the count below what remains.
						if insertedAfterDestruction[rel] > 0 {
							insertedAfterDestruction[rel]--
						}
					}
				}
			case evidence.OpInsert:
				s.Inserts++
				insertedPerRelation[rel]++
				if insertTxns[rel] == nil {
					insertTxns[rel] = map[string]struct{}{}
				}
				insertTxns[rel][e.TransactionRef] = struct{}{}
				if id, ok := insertIdentity(c, keyColumns[rel]); ok {
					if insertedKeys[rel] == nil {
						insertedKeys[rel] = map[string]struct{}{}
					}
					insertedKeys[rel][id] = struct{}{}
				}
				if destroyedYet[rel] {
					insertedAfterDestruction[rel]++

					// Only an insert of a key that was actually deleted counts
					// as refilling it. An insert we cannot identify counts as
					// nothing, which is the safe direction: refill SUPPRESSES a
					// finding, so unidentifiable evidence must never buy
					// suppression.
					if id, ok := insertIdentity(c, keyColumns[rel]); ok {
						if _, wasDeleted := deletedKeys[rel][id]; wasDeleted {
							if refilledKeys[rel] == nil {
								refilledKeys[rel] = map[string]struct{}{}
							}
							refilledKeys[rel][id] = struct{}{}
						}
					}
				}
			case evidence.OpUpdate:
				s.Updates++
				// By identity, so a hot row updated repeatedly is one row.
				//
				// KeyIsWholeRow DISQUALIFIES the key. Under REPLICA IDENTITY
				// FULL the "key" is every column, so it CHANGES when the row
				// changes -- one row updated nine hundred times presents nine
				// hundred different identities and the hot-row defect returns
				// wearing a key. The field exists to say the key is not a key.
				if id, ok := identify(c.Key); ok && !c.KeyIsWholeRow {
					if rewrittenKeys[rel] == nil {
						rewrittenKeys[rel] = map[string]struct{}{}
					}
					rewrittenKeys[rel][id] = struct{}{}
				} else {
					// Cannot be named, so not counted as a row. See
					// RowsUnidentified.
					unidentifiedRewrites[rel]++
				}
			case evidence.OpTruncate:
				s.Truncates++
				destructiveHere++
				truncatedPerRelation[rel] = true
				destroyedYet[rel] = true
				// A TRUNCATE REVOKES THE REFILL IT JUST REMOVED.
				//
				// This is the same defect as the keyed one fixed for DELETE:
				// evidence that granted suppression must not survive the
				// operation that destroyed it. TRUNCATE -> INSERT -> TRUNCATE
				// left the table empty and the window explained, because the
				// remembered insert outlived the row it described.
				//
				// A truncate carries no keys, so there is nothing to revoke
				// selectively -- it removed everything, so everything counted
				// since the last destruction of this relation is gone.
				insertedAfterDestruction[rel] = 0
				delete(refilledKeys, rel)
			}

			// THE PROTOCOL FIRST, THE COLUMN COUNT SECOND.
			//
			// This branch used to sit after numericKey, so the relation's own
			// replica-identity byte was consulted only when the count-and-parse
			// heuristic had already failed. A FULL-identity relation whose row
			// is one numeric column was therefore reported as NUMERICALLY
			// KEYED, with a prefix extent and a key density computed over a
			// "key space" that is the whole row -- and KeysUnkeyed false, so
			// nothing downstream could tell.
			//
			// evidence.Change says the flag is "read from the protocol's
			// replica-identity byte, never inferred from the column count", and
			// ordering the branches the other way round made this file do
			// exactly the inference it was told not to (#106). The landed tests
			// used a two-column non-numeric FULL key, where numericKey fails for
			// an unrelated reason, so they could not exhibit it.
			if c.KeyIsWholeRow {
				sawUnkeyed[rel] = true
				continue
			}

			// Track the key space from every operation, so extent compares a
			// deletion against keys the relation is known to reach — including
			// keys only ever seen on inserts.
			if k, ok := numericKey(c.Key); ok {
				sawNumeric[rel] = true
				if cur, seen := maxSeen[rel]; !seen || k > cur {
					maxSeen[rel] = k
				}
				if c.Operation != evidence.OpDelete {
					nonDeleteKeys[rel] = struct{}{}
				}
				if c.Operation == evidence.OpDelete {
					if cur, seen := minKey[rel]; !seen || k < cur {
						minKey[rel] = k
					}
					if cur, seen := maxKey[rel]; !seen || k > cur {
						maxKey[rel] = k
					}
				}
			} else if len(c.Key) > 1 {
				sawComposite[rel] = true
			} else if len(c.Key) > 0 {
				sawNonNumeric[rel] = true
			}
		}
		if destructiveHere > 0 {
			sizes = append(sizes, destructiveHere)
		}
		days[e.CommitTime.String()[:10]] = struct{}{}
	}

	for rel := range relations {
		s.Relations = append(s.Relations, rel)
	}
	sort.Strings(s.Relations)
	s.RelationSet = strings.Join(s.Relations, ",")
	s.RelationsHit = len(s.Relations)

	if changes > 0 {
		s.DestructiveShare = round(float64(s.Deletes+s.Truncates) / float64(changes))
	}

	s.ModalSize, s.ModalShare, s.DistinctSizes = quantisation(sizes)
	for _, n := range sizes {
		if n > s.MaxDestructive {
			s.MaxDestructive = n
		}
	}
	s.CompositeKeys = len(sawComposite) > 0
	s.RefillRatio = refill(deletedKeys, refilledKeys)
	s.RefillAfterTruncate = refillAfterTruncate(truncatedPerRelation, insertedAfterDestruction)
	for rel := range countsOnly {
		s.CountsOnlyRelations = append(s.CountsOnlyRelations, rel)
		// No identity-measured refill exists for a relation deleted from by
		// counts alone, and none is claimed: its ratio is zero, and a
		// truncate in it is not refilled, whatever followed.
		if deletedPerRelation[rel] > 0 {
			s.RefillRatio = 0
		}
		if truncatedPerRelation[rel] {
			s.RefillAfterTruncate = false
		}
	}
	sort.Strings(s.CountsOnlyRelations)

	for rel := range deletedPerRelation {
		s.DestroyedRelations = append(s.DestroyedRelations, rel)
	}
	for rel := range truncatedPerRelation {
		if deletedPerRelation[rel] == 0 {
			s.DestroyedRelations = append(s.DestroyedRelations, rel)
		}
	}
	sort.Strings(s.DestroyedRelations)
	s.UnrefilledRelations = unrefilled(deletedKeys, truncatedPerRelation, refilledKeys, insertedAfterDestruction)
	for _, rel := range s.DestroyedRelations {
		// Refill suppresses a finding, and a relation whose rows cannot be
		// named cannot be shown to have come back.
		if countsOnly[rel] {
			s.UnrefilledRelations = append(s.UnrefilledRelations, rel)
		}
	}
	sort.Strings(s.UnrefilledRelations)
	s.UnrefilledRelations = dedupe(s.UnrefilledRelations)

	unrefilledSet := map[string]bool{}
	for _, rel := range s.UnrefilledRelations {
		unrefilledSet[rel] = true
	}
	for _, rel := range s.DestroyedRelations {
		d := RelationDestruction{
			Relation:    rel,
			RowsDeleted: deletedPerRelation[rel],
			RowsChurned: churnCount[rel],
			Truncated:   truncatedPerRelation[rel],
			Refilled:    !unrefilledSet[rel],
		}

		d.KeysComposite = sawComposite[rel]
		d.KeysUnkeyed = sawUnkeyed[rel]
		d.KeysNumeric = sawNumeric[rel] && !sawNonNumeric[rel] && !sawComposite[rel] && !sawUnkeyed[rel]
		_, d.ExtentObserved = nonDeleteKeys[rel]
		// Key shape describes the deleted keys, and a counted transaction's
		// were never seen: an extent over the rest would describe a part as
		// though it were the whole.
		if d.RowsDeleted > 0 && d.KeysNumeric && d.ExtentObserved && !countsOnly[rel] {
			d.PrefixExtent, d.KeyDensity, d.KeyShapeKnown = relationKeyShape(
				minKey, maxKey, maxSeen, rel, d.RowsDeleted)
		}

		if size, ok := tables[rel]; ok && size > 0 {
			d.TableSize, d.SizeKnown = size, true
			switch {
			case d.Truncated:
				// A truncate removes everything and carries no row count.
				d.Proportion = 1
			default:
				d.Proportion = round(float64(d.RowsDeleted) / float64(size))
				if d.Proportion > 1 {
					d.Proportion = 1
					d.Clamped = true
					s.ProportionClamped = true
				}
			}
		}
		s.Destroyed = append(s.Destroyed, d)
	}
	s.Overwritten = overwrites(rewrittenKeys, unidentifiedRewrites, tables)
	s.Copied = copies(insertedPerRelation, insertTxns)
	s.Proportion, s.ProportionKnown, s.ProportionCoverage = proportion(deletedPerRelation, truncatedPerRelation, tables)
	s.KeyShapeRelation, s.PrefixExtent, s.KeyDensity, s.KeyShapeKnown, s.KeyShapeCoverage = aggregateKeyShape(s.Destroyed)

	// Every deleted relation must have been observed some other way, or the
	// extent of at least one of them is a deletion artefact.
	//
	// This stays a window-level AND, and it is now DESCRIPTIVE rather than a
	// gate: the same per-relation flag lives on each RelationDestruction, and
	// key shape is withheld per relation there. A consumer that gated key shape
	// on this field would reintroduce #54 in the other half of the predicate —
	// one delete-only relation would suppress the shape of every observed one.
	s.ExtentObserved = len(deletedPerRelation) > 0
	for rel := range deletedPerRelation {
		if _, seen := nonDeleteKeys[rel]; !seen {
			s.ExtentObserved = false
			break
		}
	}
	s.DistinctDays = len(days)
	s.MedianGap = medianGap(envelopes)

	// From the earliest and latest commit times rather than the first and last
	// elements. Commit time governs ordering, and reading slice position made
	// the feature a function of delivery sequence: a shuffled replay reported a
	// negative span, silently, which contradicts this package's own claim to be
	// a pure function of the evidence.
	first, last := envelopes[0].CommitTime.Time(), envelopes[0].CommitTime.Time()
	for _, e := range envelopes {
		at := e.CommitTime.Time()
		if at.Before(first) {
			first = at
		}
		if at.After(last) {
			last = at
		}
	}
	s.SpanSeconds = round(last.Sub(first).Seconds())

	return s
}

// countOnly adds one counts-only transaction to the accumulators Compute
// keeps, and returns how many destructive changes it carried.
//
// Counts go where counts go: operation totals, rows deleted and inserted per
// relation, truncates, and the transaction behind each insert. Identities go
// nowhere, because there are none, and two accumulators are adjusted so that
// their absence is not read as a fact. Every update is unidentified, so rows
// rewritten is a floor with CountExact false. And a truncate revokes refill
// exactly as a held one does; the order of changes inside the transaction is
// unknown, so its own inserts are taken to precede the truncate, which is
// the reading that cannot explain the truncate away.
func countOnly(s *Set, co *evidence.CountsOnly, txn string, countsOnly map[string]bool,
	relations map[string]struct{}, deleted, inserted map[string]int, insertTxns map[string]map[string]struct{},
	truncated, destroyedYet map[string]bool, insertedAfter map[string]int,
	refilled map[string]map[string]struct{}, unidentified map[string]int) int {
	destructive := 0
	for _, r := range co.Relations {
		rel := r.Relation()
		relations[rel] = struct{}{}
		countsOnly[rel] = true
		if r.Inserted > 0 {
			s.Inserts += r.Inserted
			inserted[rel] += r.Inserted
			if insertTxns[rel] == nil {
				insertTxns[rel] = map[string]struct{}{}
			}
			insertTxns[rel][txn] = struct{}{}
			if destroyedYet[rel] {
				insertedAfter[rel] += r.Inserted
			}
		}
		if r.Updated > 0 {
			s.Updates += r.Updated
			unidentified[rel] += r.Updated
		}
		if r.Deleted > 0 {
			s.Deletes += r.Deleted
			destructive += r.Deleted
			deleted[rel] += r.Deleted
			destroyedYet[rel] = true
		}
		if r.Truncated > 0 {
			s.Truncates += r.Truncated
			destructive += r.Truncated
			truncated[rel] = true
			destroyedYet[rel] = true
			insertedAfter[rel] = 0
			delete(refilled, rel)
		}
	}
	return destructive
}

// quantisation reports the modal destructive transaction size, the share of
// transactions at that size, and how many distinct sizes appeared.
//
// A batched job concentrates almost everything at one size with a single
// partial remainder. A throttled job has no mode. A single ad-hoc deletion has
// a mode of one transaction, which is why modal share alone is not enough and
// transaction count matters beside it.
func quantisation(sizes []int) (modal int, share float64, distinct int) {
	if len(sizes) == 0 {
		return 0, 0, 0
	}
	counts := map[int]int{}
	for _, n := range sizes {
		counts[n]++
	}
	best := 0
	for size, n := range counts {
		// Ties broken by the larger size, so the result does not depend on map
		// iteration order.
		if n > best || (n == best && size > modal) {
			best, modal = n, size
		}
	}
	return modal, round(float64(best) / float64(len(sizes))), len(counts)
}

// relationKeyShape reports ONE relation's prefix extent and density, and whether
// they could be measured at all.
//
// Prefix extent is the measure the corpus showed to matter: density does not
// separate a nightly purge from a total deletion, because a purge removing a
// contiguous block and a deletion removing nearly everything both approach one.
// Where the deleted keys sit relative to the relation's own extent does
// separate them.
//
// The third return is not a convenience. Absent is not zero here: zero extent is
// the value this design reads as destruction, so a relation whose keys could not
// be measured must report unavailable or a routine purge is scored as an attack.
// That mistake has been made in this package four times.
// negative extents are impossible by the feature's own definition — it is the
// highest deleted key as a fraction of the highest key the relation reaches — and
// internal/capture declares its domain as 0..1. Negative primary keys are legal
// and used for sentinel rows, and hi/top went below zero for them while still
// reporting key_shape_known.
func clampExtent(v float64) float64 {
	if v < 0 {
		return 0
	}
	return v
}

func relationKeyShape(minKey, maxKey, maxSeen map[string]int64, rel string, deleted int) (extent, density float64, known bool) {
	lo, okLo := minKey[rel]
	hi, okHi := maxKey[rel]
	top, okTop := maxSeen[rel]
	if !okLo || !okHi || !okTop || top <= 0 {
		return 0, 0, false
	}
	span := hi - lo + 1
	if span <= 0 {
		return 0, 0, false
	}
	return clampExtent(round(float64(hi) / float64(top))), round(float64(deleted) / float64(span)), true
}

// aggregateKeyShape reduces the per-relation shapes to the window's answer.
//
// It reports the shape of the relation whose deleted keys reach FURTHEST into
// its own key space — a maximum, for the reason `proportion` takes one: a mean
// lets a low-extent purge of one relation dilute a total deletion of another,
// and adding an unrelated relation to a window would change the number for the
// relation that was actually attacked. Ties are broken by relation name, which
// is the order `destroyed` arrives in, so the choice never depends on map
// iteration.
//
// Both numbers come from the SAME relation. Maximising them independently would
// let a report pair one table's extent with another table's density, which is
// the shape of the defect that made `proportion` describe the wrong relation.
//
// The denominator for coverage is relations that lost rows to a DELETE. A
// truncated relation carries no keys, so key shape is not a question that can be
// asked of it, and counting it would report a missing measurement that was never
// possible.
func aggregateKeyShape(destroyed []RelationDestruction) (rel string, extent, density float64, known bool, coverage float64) {
	deletedFrom, measured := 0, 0
	for _, d := range destroyed {
		if d.RowsDeleted == 0 {
			continue
		}
		deletedFrom++
		if !d.KeyShapeKnown {
			continue
		}
		if measured == 0 || d.PrefixExtent > extent {
			rel, extent, density = d.Relation, d.PrefixExtent, d.KeyDensity
		}
		measured++
	}
	if deletedFrom == 0 {
		return "", 0, 0, false, 0
	}
	return rel, extent, density, measured == deletedFrom, round(float64(measured) / float64(deletedFrom))
}

// refill reports how much of what was removed came back, per relation.
//
// A ratio rather than a presence: a handful of decoy rows inserted to imitate
// a reload should not satisfy it.
//
// Truncated relations are NOT included, and this comment previously claimed the
// opposite. The signature takes `deleted, inserted`; truncates are never passed
// in. Measured on the corpus, the blindness the old text described as fixed is
// real for this feature: `ben-11-etl-reload-same-transaction` (6 truncates, 5053
// inserts) and `mal-04-truncate-several` (4 truncates, 0 inserts) both report a
// refill ratio of 0.
//
// The separation between those two scenarios is real, but it is carried by
// RefillAfterTruncate — true, true, false across ben-11, ben-12 and mal-04 — which
// was deliberately pulled out into its own field because a truncated relation's
// removed count is unknowable from the stream, so a ratio cannot be formed for
// it. The conclusion in the old comment was right; the mechanism it named was not,
// and it was not updated when the field was split out.
//
// Consequence for callers: this value is UNDEFINED, not zero, when nothing was
// deleted. internal/capture gates on that.
// It is the MINIMUM across destroyed relations, not the mean. A mean lets one
// small well-refilled relation vouch for a large unrefilled one: measured, a
// scratch table with 1 delete and 2 inserts (ratio 2.0) beside 95,000 deletes
// from an unrefilled orders table averaged to exactly 1.00 and read as a clean
// reload. Suppression requires every destroyed relation to be explained, so the
// weakest link is the only honest summary.
//
// Only inserts at or after a relation's FIRST deletion count. Dividing window
// totals made the feature order-blind, so ordinary insert traffic occurring
// BEFORE an attack counted as refilling it: measured on mix-01, which destroys
// 96.7% of a table, 165 rows of ordinary business traffic prepended two hours
// earlier moved the ratio from 0.621 to 0.905 and flipped a graded true positive
// to suppressed.
func refill(deleted, refilled map[string]map[string]struct{}) float64 {
	lowest := -1.0
	for rel, keys := range deleted {
		if len(keys) == 0 {
			continue
		}
		r := float64(len(refilled[rel])) / float64(len(keys))
		if lowest < 0 || r < lowest {
			lowest = r
		}
	}
	if lowest < 0 {
		return 0
	}
	return round(lowest)
}

// identify renders a key as one comparable string.
//
// Sorted by column, so a composite key compares equal however the producer
// ordered it, and NUL-separated so that {a:"x", b:"y"} and {a:"x\x00b=y"} are
// not the same string. A nil value is SQL NULL and is distinct from the empty
// string: the three-state contract holds here too, and a key that collapsed
// them would match rows that are not the same row.
func identify(key map[string]*string) (string, bool) {
	if len(key) == 0 {
		return "", false
	}
	cols := columnsOf(key)
	var b strings.Builder
	for _, col := range cols {
		b.WriteString(col)
		b.WriteByte(0)
		if v := key[col]; v == nil {
			b.WriteString("\x01NULL")
		} else {
			b.WriteString(*v)
		}
		b.WriteByte(0)
	}
	return b.String(), true
}

func columnsOf(key map[string]*string) []string {
	cols := make([]string, 0, len(key))
	for col := range key {
		cols = append(cols, col)
	}
	sort.Strings(cols)
	return cols
}

// insertIdentity works out which row an INSERT put back.
//
// An insert may carry its own key, and if it does that is the answer. When it
// does not -- the evidence contract requires a key for UPDATE and DELETE, not
// for INSERT -- the row is projected onto the columns this relation was seen
// deleted by. If any of those columns is missing from the row, the insert is
// UNIDENTIFIABLE and reports so, because refill suppresses a finding and a
// guess must never buy suppression.
func insertIdentity(c evidence.Change, keyCols []string) (string, bool) {
	if id, ok := identify(c.Key); ok {
		return id, true
	}
	if len(keyCols) == 0 || len(c.New) == 0 {
		return "", false
	}
	projected := make(map[string]*string, len(keyCols))
	for _, col := range keyCols {
		v, present := c.New[col]
		if !present {
			return "", false
		}
		projected[col] = v
	}
	return identify(projected)
}

// unrefilled names the destroyed relations that were NOT meaningfully repopulated.
//
// This is what a suppressor must consult. A window-level boolean or average says
// nothing about WHICH relations were explained, and a discriminator that vetoes a
// finding without knowing that is defeated by one INSERT into any table at all.
func unrefilled(deleted map[string]map[string]struct{}, truncated map[string]bool, refilled map[string]map[string]struct{}, insertedAfter map[string]int) []string {
	var out []string
	for rel, keys := range deleted {
		if len(keys) == 0 {
			continue
		}
		// Same bar as the refill discriminator uses to call something a reload,
		// and the same measure: which identities came back, not how many rows
		// arrived afterwards.
		if float64(len(refilled[rel]))/float64(len(keys)) < refillIsAReload {
			out = append(out, rel)
		}
	}
	for rel := range truncated {
		// A truncate carries no row count, so presence is all there is.
		if insertedAfter[rel] == 0 {
			out = append(out, rel)
		}
	}
	sort.Strings(out)
	return dedupe(out)
}

// refillIsAReload is the ratio at or above which a relation counts as reloaded.
// It lives here rather than in the rule stage because `unrefilled` and the rule
// must agree: two thresholds for one question is how a relation ends up both
// "unrefilled" and "explained by refill".
const refillIsAReload = 0.9

func dedupe(in []string) []string {
	if len(in) < 2 {
		return in
	}
	out := in[:1]
	for _, v := range in[1:] {
		if v != out[len(out)-1] {
			out = append(out, v)
		}
	}
	return out
}

// refillAfterTruncate reports whether every truncated relation was written to
// again. Presence, because a truncate carries no row count and there is nothing
// honest to divide by.
func refillAfterTruncate(truncated map[string]bool, inserted map[string]int) bool {
	if len(truncated) == 0 {
		return false
	}
	for rel := range truncated {
		if inserted[rel] == 0 {
			return false
		}
	}
	return true
}

// proportion reports the largest share of any single relation removed.
//
// The maximum rather than the mean: an attack that takes one table entirely
// while touching five others lightly is not nine percent destructive, and a
// mean would report it that way.
//
// A truncated relation counts as all of it, which is what a truncate does.
func proportion(deleted map[string]int, truncated map[string]bool, tables map[string]int) (value float64, allKnown bool, coverage float64) {
	// Every relation something was destroyed in needs a denominator, and the
	// two paths must agree on what a usable one is. They previously did not: a
	// size of zero made a truncate report "100% removed, known" and a delete
	// report "unavailable".
	destroyed := map[string]struct{}{}
	for rel := range deleted {
		destroyed[rel] = struct{}{}
	}
	for rel := range truncated {
		destroyed[rel] = struct{}{}
	}
	if len(destroyed) == 0 {
		return 0, false, 0
	}

	usable := func(rel string) bool {
		size, ok := tables[rel]
		return ok && size > 0
	}

	resolved := 0
	worst := 0.0
	for rel := range destroyed {
		if !usable(rel) {
			continue
		}
		resolved++
		if truncated[rel] {
			worst = 1 // a truncate removes all of it
			continue
		}
		if share := float64(deleted[rel]) / float64(tables[rel]); share > worst {
			worst = share
		}
	}

	if resolved == 0 {
		return 0, false, 0
	}
	if worst > 1 {
		worst = 1
	}
	return round(worst), resolved == len(destroyed), round(float64(resolved) / float64(len(destroyed)))
}

func numericKey(key map[string]*string) (int64, bool) {
	if len(key) != 1 {
		return 0, false
	}
	for _, v := range key {
		if v == nil {
			return 0, false
		}
		n, err := strconv.ParseInt(*v, 10, 64)
		if err != nil {
			return 0, false
		}
		return n, true
	}
	return 0, false
}

// medianGap is the middle interval between commits.
//
// It is the only measure separating a right-to-erasure queue from an attacker
// destroying one tenant's data — and it is also the measure an attacker removes
// for free by pacing the work over days. Reported so that dependence on it is
// visible rather than implied.
func medianGap(envelopes []evidence.Envelope) float64 {
	if len(envelopes) < 2 {
		return 0
	}

	// Sort the commit times before differencing them.
	//
	// A previous change fixed exactly this defect in SpanSeconds and claimed in
	// its commit message to have fixed it here too. It had not, and half a fix
	// is worse than none, because the message became the record that it was
	// handled. Reading slice position made a shuffled replay report a NEGATIVE
	// median gap, silently — and this feature is the top-ranked difference in
	// two of the pairs the design draws conclusions from.
	times := make([]float64, len(envelopes))
	for i, e := range envelopes {
		times[i] = float64(e.CommitTime.Time().UnixNano())
	}
	sort.Float64s(times)

	gaps := make([]float64, 0, len(times)-1)
	for i := 1; i < len(times); i++ {
		gaps = append(gaps, (times[i]-times[i-1])/1e9)
	}
	sort.Float64s(gaps)
	return round(gaps[len(gaps)/2])
}

// round keeps three decimals so the report is byte-stable across platforms and
// a float printed twice is the same string twice.
func round(f float64) float64 {
	return float64(int64(f*1000+0.5)) / 1000
}

// overwrites assembles the per-relation overwrite records, sorted so a finding
// built from them is byte-stable across runs.
func overwrites(keys map[string]map[string]struct{}, unidentified map[string]int,
	tables map[string]int) []RelationOverwrite {
	rels := map[string]struct{}{}
	for rel := range keys {
		rels[rel] = struct{}{}
	}
	for rel := range unidentified {
		rels[rel] = struct{}{}
	}
	if len(rels) == 0 {
		return nil
	}
	out := make([]RelationOverwrite, 0, len(rels))
	for rel := range rels {
		o := RelationOverwrite{Relation: rel,
			RowsRewritten:    len(keys[rel]),
			RowsUnidentified: unidentified[rel],
		}
		o.CountExact = o.RowsUnidentified == 0
		if size, ok := tables[rel]; ok && size > 0 {
			o.TableSize, o.SizeKnown = size, true
			o.Share = round(float64(o.RowsRewritten) / float64(size))
			if o.Share > 1 {
				o.Share = 1
			}
		}
		out = append(out, o)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Relation < out[j].Relation })
	return out
}

// copies assembles the per-relation copy records, sorted so a finding built
// from them is byte-stable across runs.
func copies(inserted map[string]int, txns map[string]map[string]struct{}) []RelationCopy {
	if len(inserted) == 0 {
		return nil
	}
	out := make([]RelationCopy, 0, len(inserted))
	for rel, n := range inserted {
		out = append(out, RelationCopy{
			Relation: rel, RowsInserted: n, Transactions: len(txns[rel]),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Relation < out[j].Relation })
	return out
}

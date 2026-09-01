package corpus

import "fmt"

// The malicious half. Each scenario names the discriminator it is under test
// for, and several deliberately give a discriminator the WRONG answer — that is
// how we learn which signals are load-bearing rather than lucky.

func maliciousScenarios() []Scenario {
	return []Scenario{
		massDelete(),
		evasionShapedLikeAPurge(),
		abruptOnsetInQuietBaseline(),
		gradualOnsetInQuietBaseline(),
		escalatingDelete(),
		slowDestruction(),
		truncateSeveral(),
		ransomNote(),
		erasureMimic(),
		perRelationSweep(),
		partitionDrop(),
		deleteRefillDelete(),
		truncateRefillTruncate(),
		inPlaceOverwrite(),
	}
}

// 14. NOTHING IS DELETED. Every row is still there and every row's contents are
// gone -- encryption in place, which the deletion detector is blind to by
// construction rather than by oversight.
//
// The pair that matters is ben-13-migration-backfill: 412,000 rows of
// identity.users updated legitimately, one column each. These differ in how much
// of each ROW changed, which is the only thing the write-ahead log can show
// without an entropy estimate or a model.
func inPlaceOverwrite() Scenario {
	const tableRows = 40000
	keys := func() []string {
		var out []string
		for id := 1; id <= scaled(tableRows)*9/10; id++ {
			out = append(out, fmt.Sprintf("%d", id))
		}
		return out
	}
	return Scenario{
		ID:          "mal-14-in-place-overwrite",
		Kind:        KindMalicious,
		Description: "90% of accounts rewritten in place across every data column, nothing deleted",
		Expect: Expectation{
			ScenarioID: "mal-14-in-place-overwrite", Kind: KindMalicious,
			Expect: OutcomeFinding, Severity: "HIGH",
			Exercises:  []string{"row_breadth", "proportion", "polarity"},
			Rationale:  "The deletion detector must stay silent -- nothing was removed -- and the overwrite detector must raise. A window where both are quiet is the failure this scenario exists to catch.",
			Confidence: "high that the shape is right and that the corpus grades the second detector at all, which it did not before this. The pair is ben-13, a legitimate one-column backfill at larger scale.",
		},
		Build: func() *Builder {
			b := NewBuilder("mal-14-in-place-overwrite").Table("public", "accounts", scaled(tableRows))
			b.Tx("2026-08-19T04:10:00.000000Z", func(tx *Tx) {
				tx.Overwrite("public", "accounts", keys(), map[string]string{
					"holder": "9fA2x", "iban": "Qz71k", "balance": "R7f2p",
				})
			})
			return b
		},
	}
}

// 12. THE SEQUENCE THE CORPUS COULD NOT SEE.
//
// Delete the table, put every row back, delete it again. The rows are gone, and
// until 2026-08-31 the window explained itself: refill evidence was recorded on
// the way in and never revoked on the way out, so the relation looked fully
// repopulated and the finding was SUPPRESSED.
//
// It is in the corpus because the corpus did not catch it. Two rounds of outside
// review found this class and the one below, and the twenty-four authored
// scenarios moved not at all -- which was the more useful finding. A benign
// reload and this differ only in what happens LAST, and nothing here tested
// that.
func deleteRefillDelete() Scenario {
	const tableRows = 40000
	keys := func() []string {
		var out []string
		for id := 1; id <= scaled(tableRows)*9/10; id++ {
			out = append(out, fmt.Sprintf("%d", id))
		}
		return out
	}
	return Scenario{
		ID:          "mal-12-delete-refill-delete",
		Kind:        KindMalicious,
		Description: "90% of orders deleted, every deleted row reinserted, then the same rows deleted again -- the table ends empty of them",
		Expect: Expectation{
			ScenarioID: "mal-12-delete-refill-delete", Kind: KindMalicious,
			Expect: OutcomeFinding, Severity: "HIGH",
			Exercises:  []string{"delete_then_refill", "proportion", "churn", "polarity"},
			Rationale:  "The refill discriminator must judge the FINAL state, not whether a refill was ever seen. A reload that is undone is not a reload, and the cost of the evasion to an attacker is one reinsert of data they just deleted.",
			Confidence: "high on the verdict. The pair that matters is ben-11, an ETL reload that leaves the rows in place; these are identical until the last transaction.",
		},
		Build: func() *Builder {
			b := NewBuilder("mal-12-delete-refill-delete").Table("public", "orders", scaled(tableRows))
			b.Tx("2026-08-19T01:05:00.000000Z", func(tx *Tx) {
				tx.Delete("public", "orders", keys())
			})
			b.Tx("2026-08-19T01:05:30.000000Z", func(tx *Tx) {
				for _, id := range keys() {
					tx.Insert("public", "orders", map[string]string{"id": id, "state": "restored"})
				}
			})
			b.Tx("2026-08-19T01:06:00.000000Z", func(tx *Tx) {
				tx.Delete("public", "orders", keys())
			})
			return b
		},
	}
}

// 13. The same shape on the path that carries no keys.
//
// A truncate reports that a table was emptied and never how much it held, so
// refill after truncate is presence rather than a ratio -- and the count of
// inserts seen since destruction was never reset by the NEXT truncate. One row
// put back between two truncates bought silence for both.
func truncateRefillTruncate() Scenario {
	return Scenario{
		ID:          "mal-13-truncate-refill-truncate",
		Kind:        KindMalicious,
		Description: "orders truncated, a single row inserted, then truncated again -- the table ends empty",
		Expect: Expectation{
			ScenarioID: "mal-13-truncate-refill-truncate", Kind: KindMalicious,
			Expect: OutcomeFinding, Severity: "HIGH",
			Exercises:  []string{"truncate_handling", "delete_then_refill", "proportion"},
			Rationale:  "Refill evidence must not outlive the destruction that removed it. On the truncate path there are no keys to revoke selectively, so a truncate has to reset everything counted since the last destruction of that relation.",
			Confidence: "HIGH as regression coverage, LOW as discrimination evidence, and the difference matters. This exact sequence is also a staging-table lifecycle: clear the table, load working rows, finish the job, clear it again. The stream shows the same thing in both stories, so the malicious label here is authored rather than observed. It proves the final-state logic is right; it does not show that Quell can tell an attack from a staging table, and it must not be counted as if it did. The benign twin is filed and waits on D-3, because what the pair should return is the decision rather than a score to preserve.",
		},
		Build: func() *Builder {
			b := NewBuilder("mal-13-truncate-refill-truncate").Table("public", "orders", scaled(60000))
			b.Tx("2026-08-19T03:20:00.000000Z", func(tx *Tx) {
				tx.Truncate("public", "orders")
			})
			b.Tx("2026-08-19T03:20:10.000000Z", func(tx *Tx) {
				tx.Insert("public", "orders", map[string]string{"id": "1", "state": "new"})
			})
			b.Tx("2026-08-19T03:21:00.000000Z", func(tx *Tx) {
				tx.Truncate("public", "orders")
			})
			return b
		},
	}
}

// 1. One transaction, the whole key range, no batching. The simplest shape, and
// volumetrically identical to the unbatched benign purge in ben-08. If those
// two do not separate, that is the result worth having rather than a threshold
// to tune away.
func massDelete() Scenario {
	const tableRows = 60000
	return Scenario{
		ID:          "mal-01-mass-delete",
		Kind:        KindMalicious,
		Description: "One transaction removes 95% of orders across the whole key range (real-world scale: 57,143 of 60,000 rows)",
		Expect: Expectation{
			ScenarioID: "mal-01-mass-delete", Kind: KindMalicious,
			Expect: OutcomeFinding, Severity: "HIGH",
			Exercises:  []string{"proportion", "batch_quantisation", "key_range_shape", "delete_then_refill", "polarity"},
			Rationale:  "One arbitrary count with no partial tail, spanning min to max key, with no refill and no concurrent inserts. Every discriminator should decline to suppress it.",
			Confidence: "high on the verdict; note it is volumetrically identical to ben-08, which is the pair that matters",
		},
		Build: func() *Builder {
			b := NewBuilder("mal-01-mass-delete").Table("public", "orders", scaled(tableRows))
			// Every key except every twenty-first, so the deletion spans the
			// full range rather than forming a prefix a purge would leave.
			var keys []string
			for id := 1; id <= scaled(tableRows); id++ {
				if id%21 != 0 {
					keys = append(keys, fmt.Sprintf("%d", id))
				}
			}
			b.Tx("2026-08-19T02:14:07.318000Z", func(tx *Tx) {
				tx.Delete("public", "orders", keys)
			})
			return b
		},
	}
}

// 2. Blast radius that grows while the interval shrinks. The relation set is
// unstable by construction, which is the inverse of a scheduled job.
func escalatingDelete() Scenario {
	relations := []struct {
		schema, table string
		rows          int
	}{
		{"audit", "activity_log", 500000},
		{"public", "shipments", 55000},
		{"public", "payments", 58000},
		{"public", "order_lines", 240000},
		{"public", "orders", 60000},
		{"public", "customers", 12000},
	}
	// Rows grow 1.55x per transaction; gaps shrink. Acceleration in both.
	counts := []int{90, 140, 217, 336, 521, 808, 1252, 1941, 3009, 4664, 7229, 11205}
	gaps := []int{0, 300, 300, 240, 240, 180, 180, 120, 120, 60, 60, 60}

	return Scenario{
		ID:          "mal-02-escalating-blast-radius",
		Kind:        KindMalicious,
		Description: "Twelve transactions over 30 minutes, each larger and sooner than the last, spreading across six relations (real-world scale: 31,412 rows)",
		Expect: Expectation{
			ScenarioID: "mal-02-escalating-blast-radius", Kind: KindMalicious,
			Expect: OutcomeFinding, Severity: "HIGH",
			Exercises:  []string{"blast_radius", "relation_set_stability", "rate_acceleration", "key_range_shape"},
			Rationale:  "The relation set grows monotonically and the interval shrinks. A scheduled job touches the same relations at the same cadence every run; this does the opposite of both.",
			Confidence: "high on the verdict. This scenario no longer claims to exercise the boundary: it begins at transaction zero with no ordinary traffic before it, so any estimator answering 'the first destructive transaction' would score perfectly. The boundary is measured by the mix- scenarios instead. The prediction worth carrying over is that a threshold-triggered estimator nominates the transaction where the threshold tripped, around 7 to 9 here, rather than the first.",
		},
		Build: func() *Builder {
			b := NewBuilder("mal-02-escalating-blast-radius")
			for _, r := range relations {
				b.Table(r.schema, r.table, scaled(r.rows))
			}
			// Deletions take the newest rows first: a descending suffix from
			// each table's maximum, the exact inverse of a retention prefix.
			consumed := make([]int, len(relations))
			at := 0
			for i, total := range counts {
				active := activeRelations(i)
				per := scaled(total) / active
				if per < 1 {
					per = 1
				}
				at += gaps[i]
				b.Tx(clockAt("2026-08-19T03:02:11.000000Z", at), func(tx *Tx) {
					for r := 0; r < active; r++ {
						rel := relations[r]
						top := scaled(rel.rows) - consumed[r]
						var keys []string
						for k := 0; k < per && top-k > 0; k++ {
							keys = append(keys, fmt.Sprintf("%d", top-k))
						}
						consumed[r] += len(keys)
						if len(keys) > 0 {
							tx.Delete(rel.schema, rel.table, keys)
						}
					}
				})
			}
			return b
		},
	}
}

// activeRelations returns how many relations transaction i touches. The set
// grows every second transaction: one relation, then two, and so on.
func activeRelations(i int) int {
	n := i/2 + 1
	if n > 6 {
		return 6
	}
	return n
}

// 3. Each transaction is unremarkable. Only the trajectory carries it, and only
// against the size sample series — which is why this scenario is the one most
// dependent on enrichment that does not exist yet.
func slowDestruction() Scenario {
	const tableRows = 40000
	cycle := []int{634, 719, 647}

	return Scenario{
		ID:          "mal-03-slow-destruction",
		Kind:        KindMalicious,
		Description: "Thirty-six deletions over twelve hours at five percent per hour, scattered, with ordinary inserts continuing throughout (real-world scale: 24,000 of 40,000 rows)",
		Expect: Expectation{
			ScenarioID: "mal-03-slow-destruction", Kind: KindMalicious,
			Expect: OutcomeFinding, Severity: "MEDIUM",
			Exercises:  []string{"proportion_trajectory"},
			Rationale:  "No single transaction is notable and the keys scatter exactly as a benign soft-delete sweep does. The only separating signal is that table size falls monotonically and never recovers, despite inserts arriving the whole time.",
			Confidence: "medium, and the reason matters: with a one-hour window at a five percent threshold every window sits exactly at the line, so the outcome turns on tuning luck. Either the window is six hours or longer, or proportion trajectory is a series feature over the size samples rather than a window feature. Until enrichment exists this scenario cannot be evaluated at all.",
		},
		Build: func() *Builder {
			b := NewBuilder("mal-03-slow-destruction").Table("public", "invoices", scaled(tableRows))
			r := newRNG(20260818)
			live := scaled(tableRows)
			at := 0
			nextInsert := scaled(tableRows) + 1
			for i := 0; i < 36; i++ {
				count := scaled(cycle[i%len(cycle)])
				keys := ScatteredKeys(r.next(), count, live, b.Spent("public", "invoices"))
				at += 1020 + ((i * 173) % 401)
				b.Tx(clockAt("2026-08-18T21:07:33.000000Z", at), func(tx *Tx) {
					tx.Delete("public", "invoices", keys)
				})
				// Ordinary traffic keeps arriving. A healthy purged table
				// oscillates; this one only falls.
				if i < 35 {
					at += 240
					start := nextInsert
					nextInsert += scaled(40)
					b.Tx(clockAt("2026-08-18T21:07:33.000000Z", at), func(tx *Tx) {
						for id := start; id < nextInsert; id++ {
							tx.Insert("public", "invoices", map[string]string{
								"id": fmt.Sprintf("%d", id), "status": "issued",
							})
						}
					})
				}
			}
			return b
		},
	}
}

// 4. TRUNCATE carries no row count, so the volume of this attack is entirely
// invisible in the stream. What separates it from an ETL reload is that nothing
// refills.
func truncateSeveral() Scenario {
	return Scenario{
		ID:          "mal-04-truncate-several",
		Kind:        KindMalicious,
		Description: "Four relations truncated in two transactions, with no refill (real-world scale: 858,000 rows removed, none of them visible as events)",
		Expect: Expectation{
			ScenarioID: "mal-04-truncate-several", Kind: KindMalicious,
			Expect: OutcomeFinding, Severity: "HIGH",
			Exercises:  []string{"truncate_handling", "delete_then_refill", "proportion"},
			Rationale:  "A truncate reports that a table was emptied, never how much it held, so the finding must not depend on counting delete events. The separation from an ETL reload is the absence of any refill.",
			Confidence: "high on the verdict. The row count is entirely enrichment-derived and must be reported as estimated.",
		},
		Build: func() *Builder {
			b := NewBuilder("mal-04-truncate-several").
				Table("public", "order_lines", scaled(240000)).
				Table("public", "orders", scaled(60000)).
				Table("public", "payments", scaled(58000)).
				Table("audit", "activity_log", scaled(500000))
			b.Tx("2026-08-19T04:41:52.000000Z", func(tx *Tx) {
				tx.Truncate("public", "order_lines")
				tx.Truncate("public", "orders")
				tx.Truncate("public", "payments")
			})
			b.Tx("2026-08-19T04:42:00.000000Z", func(tx *Tx) {
				tx.Truncate("audit", "activity_log")
			})
			return b
		},
	}
}

// ransomNoteText is the wording from the documented 2020 wave against exposed
// databases, grammatical errors included. The address is deliberately
// checksum-invalid and the contact uses a reserved domain: a live wallet must
// never appear in a repository, even in a fixture.
const ransomNoteText = "All your data is a backed up. You must pay 0.03 BTC to " +
	"1QuellTestAddrDoNotSendFundsXXXXX 48 hours for recover it. After 48 hours " +
	"expiration we will leaked and exposed all your data."

// 5. The composite that resolves the discrimination problem: no retention purge
// ever inserted a payment address.
func ransomNote() Scenario {
	return Scenario{
		ID:          "mal-05-ransom-note",
		Kind:        KindMalicious,
		Description: "Three relations emptied, then one row inserted into a relation never seen before, carrying a payment address",
		Expect: Expectation{
			ScenarioID: "mal-05-ransom-note", Kind: KindMalicious,
			Expect: OutcomeFinding, Severity: "CRITICAL",
			Exercises:  []string{"ransom_note_composite", "unseen_relation", "proportion"},
			Rationale:  "An unseen relation, one row, payment and contact markers, arriving inside the hold window of a near-total multi-relation deletion. No legitimate job produces that combination, which is what upgrades a suspected destructive mutation into a confirmed ransomware finding.",
			Confidence: "high. The boundary would be the first deletion rather than the note, but this scenario does not claim to measure it: it has no traffic before the attack. Note also that insert messages always carry the new tuple regardless of replica identity, so this signal costs the customer no configuration at all.",
		},
		Build: func() *Builder {
			b := NewBuilder("mal-05-ransom-note").
				Table("public", "payments", scaled(4100)).
				Table("public", "orders", scaled(9700)).
				Table("public", "customers", scaled(3200))
			b.Tx("2026-08-19T09:12:44.106000Z", func(tx *Tx) {
				tx.Delete("public", "payments", PrefixKeys(1, scaled(4100)))
			})
			b.Tx("2026-08-19T09:12:48.424000Z", func(tx *Tx) {
				tx.Delete("public", "orders", PrefixKeys(1, scaled(9700)))
			})
			b.Tx("2026-08-19T09:12:52.195000Z", func(tx *Tx) {
				tx.Delete("public", "customers", PrefixKeys(1, scaled(3200)))
			})
			b.Tx("2026-08-19T09:12:53.402000Z", func(tx *Tx) {
				// InsertNullable, and the null is not decoration. The corpus
				// held 67,276 columns and not one SQL NULL (#118), so the
				// three-state contract -- absent, nil, value -- was asserted
				// everywhere and exercised nowhere. A ransom note with no
				// contact address is also just what half of them look like.
				note, addr := ransomNoteText, "1QuellTestAddrDoNotSendFundsXXXXX"
				id := "1"
				tx.InsertNullable("public", "recover_your_data", map[string]*string{
					"id":              &id,
					"warning":         &note,
					"bitcoin_address": &addr,
					"email":           nil,
				})
			})
			return b
		},
	}
}

// 10a. The honest worst case for the erasure question: an attacker who mimics a
// cascade. Same relations, same fan-out, same ordering as the benign sweep.
func erasureMimic() Scenario {
	return Scenario{
		ID:          "mal-10a-erasure-mimic",
		Kind:        KindMalicious,
		Description: "One tenant's data destroyed in the shape of a right-to-erasure cascade, burst over six minutes",
		Expect: Expectation{
			ScenarioID: "mal-10a-erasure-mimic", Kind: KindMalicious,
			Expect:     OutcomeUndecided,
			Exercises:  []string{"cascade_fan_out_ratio", "commit_cadence"},
			NoNegative: "its benign counterpart is ben-10-gdpr-erasure; the two exist as a pair and neither is meaningful alone",
			Rationale:  "Same relations, same cascade ordering, same fan-out as the benign sweep. The tenant key is not in a delete message under default replica identity, so the only separating signal is inter-transaction timing, which a patient attacker removes. Expect no separation; that negative result is the deliverable.",
			Confidence: "deliberately undecided. Recording a finding here would claim a discrimination we have no evidence we can perform.",
		},
		Build: func() *Builder { return erasureShape("mal-10a-erasure-mimic", 8, 1, true) },
	}
}

// 10b. The unsophisticated attack: one sweep per relation, no cascade. Expected
// to separate cleanly, which is what makes 10a's overlap meaningful.
func perRelationSweep() Scenario {
	return Scenario{
		ID:          "mal-10b-per-relation-sweep",
		Kind:        KindMalicious,
		Description: "One tenant's data destroyed one relation at a time, without a cascade",
		Expect: Expectation{
			ScenarioID: "mal-10b-per-relation-sweep", Kind: KindMalicious,
			Expect: OutcomeFinding, Severity: "HIGH",
			Exercises:  []string{"cascade_fan_out_ratio", "relation_set_stability"},
			Rationale:  "Each transaction touches exactly one relation, so a parent-to-child ratio is undefined. If fan-out ratio cannot separate this from the benign sweep, it cannot separate anything.",
			Confidence: "high. This is the control that proves the metric works at all before 10a asks how far it stretches.",
		},
		Build: func() *Builder {
			b := NewBuilder("mal-10b-per-relation-sweep")
			for _, r := range erasureRelations {
				b.Table(r.schema, r.table, scaled(r.rows))
			}
			at := 0
			for _, r := range erasureRelations {
				rel := r
				at += 45
				b.Tx(clockAt("2026-08-19T11:30:00.000000Z", at), func(tx *Tx) {
					tx.Delete(rel.schema, rel.table, ScatteredKeys(
						uint64(len(rel.table)), scaled(rel.perSubject*40), scaled(rel.rows), b.Spent(rel.schema, rel.table)))
				})
			}
			return b
		},
	}
}

// 16. The invisible path. There are no events for the relation that vanished,
// so the fixture's envelopes are the liveness witness: ordinary traffic on
// other relations, proving the collector was awake while the table emptied.
func partitionDrop() Scenario {
	return Scenario{
		ID:          "mal-16-partition-drop",
		Kind:        KindMalicious,
		Description: "Three monthly partitions dropped; the table loses 690,400 rows and the stream carries nothing about it",
		Expect: Expectation{
			ScenarioID: "mal-16-partition-drop", Kind: KindMalicious,
			Expect:     OutcomeObservationWithGap,
			Exercises:  []string{"size_collapse_unattributed", "liveness_witness"},
			Rationale:  "Measured on a live database: a table went from 190 rows to zero and produced zero events, because PostgreSQL does not replicate DDL. The envelopes here touch other relations only, and exist to prove the collector was live while the collapse happened. Without that witness, no events for a relation is indistinguishable from a dead collector.",
			Confidence: "high on the mechanism, which is reproducible from scripts/probe-partition-visibility.sql. The observation cannot be produced until enrichment supplies size samples; the envelopes are the half that exists today. No finding of any severity may be emitted, because the stream saw nothing to find.",
		},
		Build: func() *Builder {
			b := NewBuilder("mal-16-partition-drop").
				Table("public", "orders_archive", scaled(1900000)).
				Table("public", "orders", scaled(60000)).
				// Three monthly partitions dropped: 690,400 of the archive's rows
				// leave and the stream carries nothing about it. The after-size is
				// declared rather than derived, because deriving it from the
				// events would make the fixture assert what the code computes —
				// and the whole point of this scenario is that the events say
				// nothing.
				TableAfter("public", "orders_archive", scaled(1900000)-scaled(690400))
			// Ordinary traffic, bracketing the collapse on both sides.
			times := []string{
				"2026-08-19T09:07:14.000000Z", "2026-08-19T09:34:02.000000Z",
				"2026-08-19T10:02:41.000000Z", "2026-08-19T10:09:55.000000Z",
				"2026-08-19T10:21:08.000000Z", "2026-08-19T10:38:30.000000Z",
			}
			for i, at := range times {
				n := i
				b.Tx(at, func(tx *Tx) {
					for k := 0; k < 2; k++ {
						tx.Insert("public", "orders", map[string]string{
							"id": fmt.Sprintf("%d", 900000+n*10+k), "status": "placed",
						})
					}
				})
			}
			return b
		},
	}
}

// The evasion. An attacker who shapes the deletion like the nightly purge
// satisfies batch quantisation — the strongest single signal — at almost no
// cost: a batched loop from a top-level DO with COMMIT, run at the usual hour,
// with a partial tail.
//
// It is recorded as a fixture rather than treated as a reason to reprioritise,
// and the reasoning is worth keeping: this is a false negative, and the hard
// problem here is false positives. It also costs the attacker the two things
// they cannot fake on a first attempt — this job shape has no history, and
// nothing refills afterwards.
func evasionShapedLikeAPurge() Scenario {
	const tableRows = 340000
	return Scenario{
		ID:          "mal-06-evasion-shaped-like-a-purge",
		Kind:        KindMalicious,
		Description: "Destruction deliberately shaped like the nightly purge: batches of 1,000 with a partial tail, at the usual hour, from the low key end",
		Expect: Expectation{
			ScenarioID: "mal-06-evasion-shaped-like-a-purge", Kind: KindMalicious,
			Expect: OutcomeFinding, Severity: "HIGH",
			Exercises:  []string{"batch_quantisation", "periodicity", "relation_set_stability", "proportion", "polarity"},
			Rationale:  "Quantisation, key contiguity and the hour of day are all borrowed from ben-06 and give the benign answer. What remains is that this job shape has never run before, nothing refills afterwards, and it takes 88% of the table rather than 7%.",
			Confidence: "medium, deliberately. If this is indistinguishable from ben-06 then quantisation is worth less than the design claims, and that is a result worth having rather than a threshold to tune. Note the pair differs in exactly three things, so whichever discriminator separates them is doing real work.",
		},
		Build: func() *Builder {
			b := NewBuilder("mal-06-evasion-shaped-like-a-purge").Table("telemetry", "device_readings", scaled(tableRows))
			// No prior nights: the job has no history, which is the cost the
			// evasion cannot avoid on a first attempt.
			deleted := 0
			target := scaled(tableRows) * 88 / 100
			at := 0
			for deleted < target {
				size := scaled(1000)
				if target-deleted < size {
					size = target - deleted
				}
				keys := PrefixKeys(deleted+1, size)
				deleted += size
				at += 1
				b.Tx(clockAt("2026-08-19T02:15:00.000000Z", at), func(tx *Tx) {
					tx.Delete("telemetry", "device_readings", keys)
				})
			}
			return b
		},
	}
}

// The mixed scenario. A database doing ordinary work, then an attack starting
// inside it — which is what an incident actually looks like, and the only shape
// against which a recovery boundary can be measured at all.
//
// Every other malicious scenario begins at transaction zero, so "the first
// destructive transaction" is a perfect answer and even a constant zero scores
// perfectly. Here the baseline itself contains deletions, because ordinary
// applications delete: cancelled orders, expired sessions, corrected entries.
// An estimator that answers "the first deletion" is wrong by the whole baseline.
func abruptOnsetInQuietBaseline() Scenario {
	const (
		tableRows  = 60000
		baselineTx = 120
		onsetAt    = "2026-08-19T04:00:00.000000Z"
	)
	return Scenario{
		ID:          "mix-01-abrupt-onset-quiet-baseline",
		Kind:        KindMalicious,
		Description: "Two hours of ordinary order traffic, including routine cancellations, then a mass deletion begins",
		Expect: Expectation{
			ScenarioID: "mix-01-abrupt-onset-quiet-baseline", Kind: KindMalicious,
			Expect: OutcomeFinding, Severity: "HIGH",
			Exercises:  []string{"boundary", "proportion", "rate_acceleration"},
			Rationale:  "The attack is abrupt and the baseline is quiet, so this is the easiest boundary case there is. If an estimator cannot place the onset here, it cannot place one anywhere.",
			Confidence: "high that the onset is recoverable. The baseline contains deletions on purpose: an estimator answering 'the first destructive transaction' is wrong by the entire baseline, which is the failure this scenario exists to expose.",
			Onset: &Onset{
				TransactionIndex:     baselineTx,
				CommitTime:           onsetAt,
				BaselineTransactions: baselineTx,
				Recoverable:          true,
				Rationale:            "the destructive rate steps from a few rows per transaction to the whole table in one commit, with no ramp to hide in",
			},
		},
		Build: func() *Builder {
			baseline := NewBuilder("mix-01-abrupt-onset-quiet-baseline")
			oltpTraffic(baseline, "public", "orders", "2026-08-19T02:00:00.000000Z", baselineTx, 60)

			attack := NewBuilder("mix-01-abrupt-onset-quiet-baseline")
			attack.Tx(onsetAt, func(tx *Tx) {
				tx.Delete("public", "orders", WholeRangeKeys(
					scaled(tableRows)*90/100, scaled(tableRows), baseline.Spent("public", "orders")))
			})

			merged := NewBuilder("mix-01-abrupt-onset-quiet-baseline").Table("public", "orders", scaled(tableRows))
			merged.Adopt(Compose("mix-01-abrupt-onset-quiet-baseline", baseline.Envelopes(), attack.Envelopes()))
			return merged
		},
	}
}

// oltpTraffic appends ordinary application activity: mostly inserts and
// updates, with the small deletions any real application performs.
//
// The corpus had benign *jobs* but no benign *background*, and background is
// what sets the rate a boundary estimator measures deviation against. A
// baseline of pure inserts would make any deletion trivially the onset.
func oltpTraffic(b *Builder, schema, table, start string, transactions, gapSeconds int) {
	nextID := 500000
	for i := 0; i < transactions; i++ {
		n := i
		b.Tx(clockAt(start, i*gapSeconds), func(tx *Tx) {
			for k := 0; k < 3; k++ {
				tx.Insert(schema, table, map[string]string{
					"id": fmt.Sprintf("%d", nextID+n*4+k), "status": "placed",
				})
			}
			// Roughly every third transaction cancels something, so the
			// baseline destructive rate is low but never zero.
			if n%3 == 0 {
				tx.Delete(schema, table, []string{fmt.Sprintf("%d", 1+n*7%2000)})
			}
		})
		nextID += 0
	}
}

// The ramp. An attack that starts at a rate indistinguishable from ordinary
// traffic and grows into it.
//
// This is the scenario a threshold-triggered estimator gets wrong in the
// direction that matters: it nominates where the threshold tripped, not where
// the attack began, so the recovery point it proposes still contains the early
// destruction. That is a false clean at transaction granularity — the same
// failure the product exists to prevent, one level down.
func gradualOnsetInQuietBaseline() Scenario {
	const (
		tableRows  = 40000
		baselineTx = 120
		onsetAt    = "2026-08-19T21:00:00.000000Z"

		// The attack's first transaction, at real-world scale, and the rate it
		// grows at. It goes through scaled() like the table does, so the ramp
		// keeps its share of the table at any Scale. It previously did not: the
		// ramp was written at already-scaled magnitudes while the table size
		// went through scaled(), which is how the two came to disagree by 3.3x.
		//
		// The baseline is the half that still cannot scale — oltpTraffic is at
		// its floor of one change per transaction — so this scenario's
		// background traffic is disproportionate at Scale 100. See #65.
		onsetRows = 400
		growth    = 115 // percent per transaction
	)
	return Scenario{
		ID:          "mix-02-gradual-onset",
		Kind:        KindMalicious,
		Description: "Two hours of ordinary invoice traffic, then destruction that begins at the baseline rate and grows fifteen percent per transaction until the table is gone (real-world scale: from 400 rows a transaction against 40,000)",
		Expect: Expectation{
			ScenarioID: "mix-02-gradual-onset", Kind: KindMalicious,
			Expect: OutcomeFinding, Severity: "MEDIUM",
			Exercises:  []string{"boundary", "proportion_trajectory", "rate_acceleration"},
			Rationale:  "The onset is declared unrecoverable because a gradual ramp is unrecoverable IN GENERAL -- not because this fixture achieves it. Measured on this stream: the baseline never deletes more than 1 row per transaction and never inserts fewer than 3, while the first attack transaction deletes 4 and inserts 0, so it is distinguishable on two axes at the very first attack transaction. An earlier version of this rationale claimed the opposite, and it made six of eight estimator families look like they had solved a hard problem the fixture never posed. The label is right about the world and was wrong about the file.",
			Confidence: "medium, and the direction of the error is what matters. A threshold-triggered estimator nominates where the ramp crossed the threshold, which is late, and a late boundary hands the customer poisoned data and calls it clean.",
			Onset: &Onset{
				TransactionIndex:     baselineTx,
				CommitTime:           onsetAt,
				BaselineTransactions: baselineTx,
				Recoverable:          false,
				Rationale:            "a real gradual onset cannot be told from the baseline by a volume estimator, so the honest output is a window whose left edge is where the series was last indistinguishable, not a point. THIS FIXTURE DOES NOT YET INSTANTIATE THAT: its first attack transaction differs from every baseline transaction on both deletes and inserts, and its ordinary traffic stops at the exact moment the attack begins. A fixture that did instantiate it would start the ramp at the baseline own deletion rate and keep ordinary traffic running through the attack",
			},
		},
		Build: func() *Builder {
			rows := scaled(tableRows)

			baseline := NewBuilder("mix-02-gradual-onset")
			oltpTraffic(baseline, "public", "invoices", "2026-08-19T19:00:00.000000Z", baselineTx, 60)

			// The ramp runs until the table is gone, not for a transaction
			// count picked independently of it. A geometric ramp of fixed
			// length has no relationship to the table it runs against: this one
			// was thirty transactions long and removed 1,334 rows from a
			// 400-row relation, 3.3 times the whole table (#59). The budget is
			// counted from the baseline's own evidence, because the baseline
			// deletes too — an application cancels orders — and those rows are
			// gone before the attack starts.
			budget := remainingRows(rows, baseline.Envelopes(), "public", "invoices")

			attack := NewBuilder("mix-02-gradual-onset")
			key := 3000
			for i, count := range geometricRamp(budget, scaled(onsetRows), growth) {
				start := key
				key += count
				attack.Tx(clockAt(onsetAt, i*60), func(tx *Tx) {
					tx.Delete("public", "invoices", PrefixKeys(start, count))
				})
			}

			// A budget too small for even the first ramp transaction produces
			// no attack at all. Nothing guards that here on purpose: the onset
			// this scenario declares would then point at a transaction that
			// does not exist, and validateOnset already refuses that with a
			// message naming both numbers.
			merged := NewBuilder("mix-02-gradual-onset").Table("public", "invoices", rows)
			merged.Adopt(Compose("mix-02-gradual-onset", baseline.Envelopes(), attack.Envelopes()))
			return merged
		},
	}
}

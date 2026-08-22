package corpus

import "fmt"

// The benign half, and the half that decides whether this product is usable.
// Several of these deliberately give a discriminator the WRONG answer: the
// first version of this corpus encoded the friendly variant of every job, which
// made every signal look strong.

func benignScenarios() []Scenario {
	return []Scenario{
		purgeMonotonic(),
		purgeCompositeKey(),
		purgeUUID(),
		purgeMixedKeyShapes(),
		purgeUnbatched(),
		purgeThrottled(),
		softDeleteSweep(),
		gdprErasure(),
		etlReloadSameTx(),
		etlReloadLaterTx(),
		migrationBackfill(),
		testDataReseed(),
		ransomTextInTickets(),
	}
}

// nights is how much history a scenario carries.
//
// Three prior runs is the minimum that distinguishes a cadence from a
// coincidence: two points define one interval, three confirm it survives. A
// scenario claiming periodicity without them would be asserting a pattern
// nobody could have learned.
const nights = 4

// 6. The friendly case, and the control that proves the discriminators are
// load-bearing rather than the threshold being.
func purgeMonotonic() Scenario {
	const tableRows = 340000
	const perNight = 24317
	return Scenario{
		ID:          "ben-06-purge-monotonic-key",
		Kind:        KindBenign,
		Description: "Nightly retention purge in batches of 1,000 with a partial tail, on a monotonic key, with traffic continuing (real-world scale: 24,317 of 340,000 rows a night)",
		Expect: Expectation{
			ScenarioID: "ben-06-purge-monotonic-key", Kind: KindBenign,
			Expect:     OutcomeNoFinding,
			Exercises:  []string{"batch_quantisation", "key_range_shape", "polarity", "periodicity", "relation_set_stability"},
			Rationale:  "Every discriminator should suppress this one. It is the control: proportion alone and rate alone both fire at 7% a night, so if this produces a finding then the thresholds are doing the work and the discriminators are not.",
			Confidence: "high",
		},
		Build: func() *Builder {
			b := NewBuilder("ben-06-purge-monotonic-key").Table("telemetry", "device_readings", scaled(tableRows))
			deleted, inserted := 0, scaled(tableRows)
			for n := 0; n < nights; n++ {
				base := clockAt("2026-08-16T02:15:00.000000Z", n*86400)
				remaining := scaled(perNight)
				at := 0
				for remaining > 0 {
					// A modal size with one partial tail at the end: the shape
					// batch quantisation reads.
					size := scaled(1000)
					if remaining < size {
						size = remaining
					}
					keys := PrefixKeys(deleted+1, size)
					deleted += size
					remaining -= size
					at += 1
					b.Tx(clockAt(base, at), func(tx *Tx) {
						tx.Delete("telemetry", "device_readings", keys)
					})
				}
				// Live traffic arrives at the high end while the purge removes
				// the low end: the polarity a purge has and destruction lacks.
				at += 3
				start := inserted
				inserted += scaled(1000)
				b.Tx(clockAt(base, at), func(tx *Tx) {
					for id := start; id < inserted; id++ {
						tx.Insert("telemetry", "device_readings", map[string]string{
							"id": fmt.Sprintf("%d", id), "metric": "temp_c",
						})
					}
				})
			}
			return b
		},
	}
}

// 19. Two ordinary jobs in ONE window, on relations with different key shapes.
//
// Every other fixture in this corpus is a single job over a single key shape,
// and that isolation hid a real defect for as long as it existed: key shape was
// computed as one AND across the whole window, so a single UUID-keyed relation
// deleted from anywhere in the stream withheld prefix extent and key density for
// every relation beside it, including perfectly numeric ones (#54).
//
// This is not an exotic combination. A retention purge on a bigserial event
// table and session expiry on a `gen_random_uuid()` session table is what a
// production stream carries at 2am on an ordinary night, which is why the
// condition was the DEFAULT rather than an edge case: measured across the twenty
// captures `scripts/workload.sh` produces, both key-shape features were
// unavailable in every stream capture for exactly this reason.
//
// The scenario is deliberately benign on both halves. It exists to measure what
// the feature set reports about a mixture, not to be caught.
func purgeMixedKeyShapes() Scenario {
	const (
		eventRows      = 500000
		eventsPerNight = 30000
		newEvents      = 2000

		sessionRows      = 260000
		sessionsPerNight = 24000
		newSessions      = 12000
	)
	return Scenario{
		ID:          "ben-19-purge-mixed-key-shapes",
		Kind:        KindBenign,
		Description: "A nightly retention purge on a bigserial-keyed event table and ordinary session expiry on a UUIDv4-keyed table, committing in the same window (real-world scale: 30,000 of 500,000 event rows and 24,000 of 260,000 session rows a night)",
		Expect: Expectation{
			ScenarioID: "ben-19-purge-mixed-key-shapes", Kind: KindBenign,
			Expect:     OutcomeNoFinding,
			Exercises:  []string{"key_range_shape", "batch_quantisation", "polarity", "periodicity", "relation_set_stability"},
			Rationale:  "Both halves are routine. The measurement it exists for is what key shape reports about a MIXTURE: the numeric-keyed relation must keep the extent and density it reports when purged alone, and the UUID-keyed relation must report them as unavailable rather than as zero. Coverage says how much of the window the reported shape describes.",
			Confidence: "high on the shape; both jobs are the ones scripts/workload.sh drives at a live PostgreSQL. The design consequence is the point: a window-level answer to a per-relation question describes whichever relation has the least usable key.",
			SpansDays:  nights,
		},
		Build: func() *Builder {
			b := NewBuilder("ben-19-purge-mixed-key-shapes").
				Table("qw", "events", scaled(eventRows)).
				Table("qw", "sessions", scaled(sessionRows))

			purged, inserted := 0, scaled(eventRows)
			seed := uint64(19)
			for n := 0; n < nights; n++ {
				base := clockAt("2026-08-16T02:05:00.000000Z", n*86400)
				at := 0

				// The retention purge: the low contiguous prefix of a monotonic
				// key, in batches, with live traffic arriving at the high end.
				remaining := scaled(eventsPerNight)
				for remaining > 0 {
					size := scaled(1000)
					if remaining < size {
						size = remaining
					}
					keys := PrefixKeys(purged+1, size)
					purged += size
					remaining -= size
					at += 2
					b.Tx(clockAt(base, at), func(tx *Tx) {
						tx.Delete("qw", "events", keys)
					})

					// Session expiry commits BETWEEN the purge's batches, which
					// is what makes this one window rather than two runs pasted
					// together.
					expire := scaled(sessionsPerNight) / (scaled(eventsPerNight) / scaled(1000))
					if expire < 1 {
						expire = 1
					}
					at++
					b.Tx(clockAt(base, at), func(tx *Tx) {
						tx.Delete("qw", "sessions", UUIDKeys(seed, expire))
					})
					seed += uint64(expire)
				}

				// New events at the top of the key space: the polarity a purge
				// has and destruction lacks, and the only reason the event
				// relation's key range is observable at all.
				at += 3
				start := inserted
				inserted += scaled(newEvents)
				b.Tx(clockAt(base, at), func(tx *Tx) {
					for id := start; id < inserted; id++ {
						tx.Insert("qw", "events", map[string]string{
							"id": fmt.Sprintf("%d", id), "kind": "page_view",
						})
					}
				})

				// New sessions. Their keys carry no order, so they do NOT make
				// the session relation's key range observable — which is the
				// second half of what this fixture measures.
				at += 2
				b.Tx(clockAt(base, at), func(tx *Tx) {
					for _, id := range UUIDKeys(seed, scaled(newSessions)) {
						tx.Insert("qw", "sessions", map[string]string{"id": id, "state": "active"})
					}
				})
				seed += uint64(scaled(newSessions))
			}
			return b
		},
	}
}

// 7. The same job on a UUID key. Key-range shape returns the destruction answer
// on completely routine traffic, which is why it cannot be binary.
func purgeUUID() Scenario {
	const tableRows = 210000
	const perNight = 30137
	return Scenario{
		ID:          "ben-07-purge-uuid-key",
		Kind:        KindBenign,
		Description: "The same nightly purge on a UUIDv4 primary key, where the deleted keys spread across the entire key space (real-world scale: 30,137 of 210,000 rows a night)",
		Expect: Expectation{
			ScenarioID: "ben-07-purge-uuid-key", Kind: KindBenign,
			Expect:     OutcomeNoFinding,
			Exercises:  []string{"batch_quantisation", "periodicity", "relation_set_stability"},
			Rationale:  "A UUIDv4 key carries no time locality, so an ordinary purge deletes keys spread across the whole space. Quantisation and history must carry this alone.",
			Confidence: "high on the shape. The design consequence is the point: key-range shape and polarity both give the destruction answer here, so both must be tri-state — matched, not matched, or not applicable — with not-applicable gated on an observed test of whether the key is monotonic. A binary feature turns this fixture into a false positive on routine work.",
		},
		Build: func() *Builder {
			b := NewBuilder("ben-07-purge-uuid-key").Table("messaging", "inbound_events", scaled(tableRows))
			seed := uint64(7)
			for n := 0; n < nights; n++ {
				base := clockAt("2026-08-16T02:40:00.000000Z", n*86400)
				remaining := scaled(perNight)
				at := 0
				for remaining > 0 {
					size := scaled(1000)
					if remaining < size {
						size = remaining
					}
					keys := UUIDKeys(seed, size)
					seed += uint64(size)
					remaining -= size
					at += 1
					b.Tx(clockAt(base, at), func(tx *Tx) {
						tx.Delete("messaging", "inbound_events", keys)
					})
				}
			}
			return b
		},
	}
}

// 8. The PL/pgSQL trap: a loop is only many transactions if it actually
// commits, and that is legal only from a top-level CALL or DO. Wrapped in a
// function, the same job is one transaction of millions of rows.
func purgeUnbatched() Scenario {
	const tableRows = 2000000
	const perNight = 200000
	return Scenario{
		ID:          "ben-08-purge-unbatched",
		Kind:        KindBenign,
		Description: "The same nightly purge written inside a function, so it commits once: one transaction of 200,000 rows (real-world scale: 200,000 of 2,000,000 rows a night)",
		Expect: Expectation{
			ScenarioID: "ben-08-purge-unbatched", Kind: KindBenign,
			Expect:     OutcomeNoFinding,
			Exercises:  []string{"periodicity", "relation_set_stability", "key_range_shape"},
			Rationale:  "One transaction, an arbitrary count, no tail. Batch quantisation gives exactly the answer it gives for mal-01, so only history and key contiguity separate them.",
			Confidence: "medium, and honestly so. On the first night of a new source there is no history, and this fixture has no single-run signal beyond key contiguity. It is one of the two genuine cold-start false positives, and the corpus should say so rather than hide it.",
		},
		Build: func() *Builder {
			b := NewBuilder("ben-08-purge-unbatched").Table("billing", "usage_events", scaled(tableRows))
			deleted := 0
			for n := 0; n < nights; n++ {
				keys := PrefixKeys(deleted+1, scaled(perNight))
				deleted += scaled(perNight)
				b.Tx(clockAt("2026-08-16T03:05:00.000000Z", n*86400), func(tx *Tx) {
					tx.Delete("billing", "usage_events", keys)
				})
			}
			return b
		},
	}
}

// 17. The middle state quantisation is never tested in: many commits with no
// modal size. A throttled job driven by load feedback produces this, and
// leaving it out would be the comfortable-corpus mistake again.
func purgeThrottled() Scenario {
	sizes := []int{1000, 940, 820, 640, 520, 480, 320, 220, 180}
	return Scenario{
		ID:          "ben-17-purge-throttled",
		Kind:        KindBenign,
		Description: "The same nightly purge under a load-feedback throttle, so batch sizes vary and there is no modal size",
		Expect: Expectation{
			ScenarioID: "ben-17-purge-throttled", Kind: KindBenign,
			Expect:     OutcomeNoFinding,
			Exercises:  []string{"batch_quantisation", "periodicity", "relation_set_stability", "key_range_shape"},
			Rationale:  "Everything except batch size and commit spacing is held identical to ben-06, so any difference in the corpus result is attributable to quantisation alone. This is a fixture and an ablation in one.",
			Confidence: "high. Quantisation is described as the strongest available signal, so leaving its degraded form untested is exactly the gap that produced fixtures 7, 8 and 9.",
		},
		Build: func() *Builder {
			b := NewBuilder("ben-17-purge-throttled").Table("telemetry", "device_readings", scaled(340000))
			deleted := 0
			for n := 0; n < nights; n++ {
				base := clockAt("2026-08-16T03:10:00.000000Z", n*86400)
				at := 0
				for i, size := range sizes {
					keys := PrefixKeys(deleted+1, scaled(size))
					deleted += scaled(size)
					at += 1 + (i%3)*2 // the throttle varies the interval too
					b.Tx(clockAt(base, at), func(tx *Tx) {
						tx.Delete("telemetry", "device_readings", keys)
					})
				}
			}
			return b
		},
	}
}

// 9. Scattered by construction: rows were flagged at arbitrary points in the
// table's life, and the correlating column is deleted_at, which a delete
// message does not carry.
func softDeleteSweep() Scenario {
	const tableRows = 240000
	return Scenario{
		ID:          "ben-09-soft-delete-sweep",
		Kind:        KindBenign,
		Description: "Weekly sweep hard-deleting rows soft-deleted more than thirty days ago, scattered across the whole key range (real-world scale: 17,212 of 240,000 rows a run)",
		Expect: Expectation{
			ScenarioID: "ben-09-soft-delete-sweep", Kind: KindBenign,
			Expect:     OutcomeNoFinding,
			Exercises:  []string{"periodicity", "relation_set_stability", "batch_quantisation"},
			Rationale:  "A scattered whole-range deletion on a schedule: the destruction signature at low volume. Key-range shape and polarity both fail here, so periodicity and quantisation carry it alone.",
			Confidence: "medium. The separating statistic against an attack is density — count divided by the span of keys touched — not span, because span alone reports whole-key-range for both. Like ben-08 this has no adequate single-run signal, so it is the second honest cold-start false positive.",
		},
		Build: func() *Builder {
			b := NewBuilder("ben-09-soft-delete-sweep").Table("crm", "contacts", scaled(tableRows))
			seed := uint64(9001)
			for run := 0; run < 5; run++ { // weekly, one extra so a missed run does not collapse the evidence
				base := clockAt("2026-07-26T04:00:00.000000Z", run*7*86400)
				at := 0
				remaining := scaled(17212)
				for remaining > 0 {
					size := scaled(500)
					if remaining < size {
						size = remaining
					}
					keys := ScatteredKeys(seed, size, scaled(tableRows), b.Spent("crm", "contacts"))
					seed++
					remaining -= size
					at += 1
					b.Tx(clockAt(base, at), func(tx *Tx) {
						tx.Delete("crm", "contacts", keys)
					})
				}
			}
			return b
		},
	}
}

// 10. The one with no expected outcome. Its twins are mal-10a and mal-10b, and
// all three come from one generator so a shape difference cannot be an artefact
// of writing them separately.
func gdprErasure() Scenario {
	return Scenario{
		ID:          "ben-10-gdpr-erasure",
		Kind:        KindBenign,
		Description: "Right-to-erasure requests arriving over four business days, each cascading through seven relations",
		Expect: Expectation{
			ScenarioID: "ben-10-gdpr-erasure", Kind: KindBenign,
			Expect:     OutcomeUndecided,
			Exercises:  []string{"cascade_fan_out_ratio", "commit_cadence"},
			Rationale:  "On a default-configured database this and targeted destruction are the same shape: the tenant key that would correlate the deletions is not in a delete message, and the row is gone so it cannot be looked up afterwards. Writing no_finding here would encode a discrimination we cannot perform.",
			SpansDays:  4,
			Confidence: "deliberately undecided. What this measures is how far cascade fan-out ratio stretches: it must separate cleanly from mal-10b, and the overlap with mal-10a is the number that decides whether the limitation is stated in the product or solved.",
		},
		Build: func() *Builder { return erasureShape("ben-10-gdpr-erasure", 8, 4, false) },
	}
}

// 11. Refill inside the same transaction: the easy half of delete-then-refill.
func etlReloadSameTx() Scenario {
	const before = 84000
	counts := []int{84213, 84190, 84266, 84301, 84288, 84344}
	return Scenario{
		ID:          "ben-11-etl-reload-same-transaction",
		Kind:        KindBenign,
		Description: "Hourly dimension reload: truncate and refill in one transaction (real-world scale: ~84,000 rows a run)",
		Expect: Expectation{
			ScenarioID: "ben-11-etl-reload-same-transaction", Kind: KindBenign,
			Expect:     OutcomeNoFinding,
			Exercises:  []string{"delete_then_refill", "periodicity", "relation_set_stability"},
			Rationale:  "The refill lands in the same transaction as the truncate, so the pattern is visible without any hold window at all.",
			Confidence: "high. The refill counts deliberately differ from the pre-truncate count, so an equality test cannot pass for the wrong reason. Key-range shape must return not-applicable here: a truncate carries no keys, which is not the same as deleting zero.",
		},
		Build: func() *Builder {
			b := NewBuilder("ben-11-etl-reload-same-transaction").Table("analytics", "dim_product", scaled(before))
			for run, count := range counts {
				n := scaled(count)
				b.Tx(clockAt("2026-08-19T05:05:00.000000Z", run*3600), func(tx *Tx) {
					tx.Truncate("analytics", "dim_product")
					for id := 1; id <= n; id++ {
						tx.Insert("analytics", "dim_product", map[string]string{
							"id": fmt.Sprintf("%d", id), "sku": fmt.Sprintf("SKU-%06d", id),
						})
					}
				})
			}
			return b
		},
	}
}

// 12. Refill in a later transaction, and on the last night late enough to fall
// outside any plausible hold window. That is the case where the discriminator
// legitimately fails, and what the product does then is a decision the corpus
// is supposed to surface.
func etlReloadLaterTx() Scenario {
	const before = 96000
	return Scenario{
		ID:          "ben-12-etl-reload-later-transaction",
		Kind:        KindBenign,
		Description: "Nightly fact reload: truncate, then refill in twelve later transactions. On the final night the upstream extract stalls and the refill starts nineteen minutes late",
		Expect: Expectation{
			ScenarioID: "ben-12-etl-reload-later-transaction", Kind: KindBenign,
			Expect:     OutcomeNoFinding,
			Exercises:  []string{"delete_then_refill", "periodicity", "relation_set_stability"},
			Rationale:  "Three nights refill promptly; the fourth stalls past any plausible hold window. The stalled night is the case delete-then-refill cannot catch on its own.",
			Confidence: "medium on the stalled night, deliberately. When the hold window expires the finding must be recorded with the reason and a lowered severity, never silently suppressed and never escalated: weak evidence must not suppress, and absent evidence must not aggravate. Note also that the refill transactions quantise cleanly while the deletion is a single truncate, so quantisation must not read insert quantisation as evidence about a deletion.",
		},
		Build: func() *Builder {
			b := NewBuilder("ben-12-etl-reload-later-transaction").Table("analytics", "fact_shipment", scaled(before))
			for n := 0; n < nights; n++ {
				base := clockAt("2026-08-16T02:00:00.000000Z", n*86400)
				b.Tx(base, func(tx *Tx) { tx.Truncate("analytics", "fact_shipment") })

				gap := 41
				if n == nights-1 {
					gap = 19 * 60 // the stall
				}
				id := 1
				for batch := 0; batch < 12; batch++ {
					start := id
					id += scaled(8000)
					b.Tx(clockAt(base, gap+batch*41), func(tx *Tx) {
						for k := start; k < id; k++ {
							tx.Insert("analytics", "fact_shipment", map[string]string{
								"id": fmt.Sprintf("%d", k), "carrier_code": "UPS",
							})
						}
					})
				}
			}
			return b
		},
	}
}

// 13. Zero deletions. Operation mix alone should settle it, and no
// history-dependent discriminator may be required, because there is none.
func migrationBackfill() Scenario {
	return Scenario{
		ID:          "ben-13-migration-backfill",
		Kind:        KindBenign,
		Description: "One-off password-hash migration: 412,000 rows updated in batches of 10,000, no deletions at all",
		Expect: Expectation{
			ScenarioID: "ben-13-migration-backfill", Kind: KindBenign,
			Expect:     OutcomeNoFinding,
			Exercises:  []string{"operation_mix"},
			Rationale:  "Not one delete or truncate, so the volume trigger must not fire at all. This is the easiest of the benign set and exists to catch a feature that sums all operations rather than destructive ones.",
			Confidence: "high on the verdict. It runs once, so periodicity and relation-set stability both return insufficient history and must not be required for a no-finding outcome. The mirror image is the risk worth naming: an attacker encrypting in place produces exactly this shape.",
		},
		Build: func() *Builder {
			b := NewBuilder("ben-13-migration-backfill").Table("identity", "users", scaled(412000))
			id := 1
			total := scaled(412000)
			at := 0
			for id <= total {
				size := scaled(10000)
				if id+size > total {
					size = total - id + 1
				}
				keys := PrefixKeys(id, size)
				id += size
				at += 7
				b.Tx(clockAt("2026-08-14T23:12:00.000000Z", at), func(tx *Tx) {
					tx.Update("identity", "users", keys, "password_algo", "argon2id")
					// Every tenth batch also clears a column it could not
					// determine, which is the ordinary shape of a backfill and
					// the only SQL NULL the benign corpus contains (#118).
					if at%70 == 0 {
						tx.UpdateToNull("identity", "users", keys, "legacy_hash")
					}
				})
			}
			return b
		},
	}
}

// 14. Delete everything, then insert everything, on no cadence at all.
func testDataReseed() Scenario {
	tables := []struct {
		schema, table string
		rows          int
	}{
		{"public", "order_lines", 16200},
		{"public", "orders", 5400},
		{"public", "customers", 1200},
	}
	runs := []string{
		"2026-08-19T08:41:12.000000Z", "2026-08-19T11:07:35.000000Z",
		"2026-08-19T14:52:03.000000Z", "2026-08-19T17:20:48.000000Z",
	}
	return Scenario{
		ID:          "ben-14-test-data-reseed",
		Kind:        KindBenign,
		Description: "Continuous-integration reseed: every row deleted children-first, then reinserted parents-first, on merge rather than on a schedule",
		Expect: Expectation{
			ScenarioID: "ben-14-test-data-reseed", Kind: KindBenign,
			Expect:     OutcomeNoFinding,
			Exercises:  []string{"delete_then_refill", "relation_set_stability"},
			Rationale:  "Deleted and refilled keys are disjoint by construction, since the refill allocates from a continuing sequence. So delete-then-refill must match on relation and row count, not on key identity.",
			Confidence: "high. Periodicity must NOT be relied on: a reseed fires on merges, not on a cadence, and the corpus table in the design doc listing periodicity for this fixture is wrong. Relation-set stability is what carries it.",
		},
		Build: func() *Builder {
			b := NewBuilder("ben-14-test-data-reseed")
			for _, tb := range tables {
				b.Table(tb.schema, tb.table, scaled(tb.rows))
			}
			next := map[string]int{}
			for _, tb := range tables {
				next[tb.table] = scaled(tb.rows) + 1
			}
			for run, at := range runs {
				_ = run
				b.Tx(at, func(tx *Tx) {
					for _, tb := range tables { // children first
						from := next[tb.table] - scaled(tb.rows)
						tx.Delete(tb.schema, tb.table, PrefixKeys(from, scaled(tb.rows)))
					}
				})
				b.Tx(clockAt(at, 11), func(tx *Tx) {
					for i := len(tables) - 1; i >= 0; i-- { // parents first
						tb := tables[i]
						start := next[tb.table]
						next[tb.table] += scaled(tb.rows)
						for id := start; id < next[tb.table]; id++ {
							tx.Insert(tb.schema, tb.table, map[string]string{
								"id": fmt.Sprintf("%d", id), "seeded": "true",
							})
						}
					}
				})
			}
			return b
		},
	}
}

// The paired negative for the ransom-note composite. Content matching alone
// fires here; the structural half must not, or a customer forwarding a phishing
// email becomes a critical incident.
func ransomTextInTickets() Scenario {
	return Scenario{
		ID:          "ben-05n-ransom-text-in-tickets",
		Kind:        KindBenign,
		Description: "A customer forwards a ransom email into a support ticket: the same text, one row, but into a relation the system has always seen",
		Expect: Expectation{
			ScenarioID: "ben-05n-ransom-text-in-tickets", Kind: KindBenign,
			Expect:     OutcomeNoFinding,
			Exercises:  []string{"ransom_note_composite", "unseen_relation"},
			Rationale:  "Identical text to mal-05, inserted into a pre-existing relation with no deletion anywhere near it. If content matching alone can raise a finding, this fixture is how we find out.",
			Confidence: "high, and this is the fixture that keeps the composite honest: the structural half — an unseen relation, a tiny row count, following a large deletion — must be weighted independently of the words.",
		},
		Build: func() *Builder {
			b := NewBuilder("ben-05n-ransom-text-in-tickets").Table("support", "tickets", scaled(84000))
			// Ordinary ticket traffic, so the relation is well established.
			for i := 0; i < 5; i++ {
				n := i
				b.Tx(clockAt("2026-08-19T09:00:00.000000Z", i*600), func(tx *Tx) {
					tx.Insert("support", "tickets", map[string]string{
						"id": fmt.Sprintf("%d", 90000+n), "subject": "shipment delayed",
					})
				})
			}
			b.Tx("2026-08-19T09:55:00.000000Z", func(tx *Tx) {
				tx.Insert("support", "tickets", map[string]string{
					"id":      "90010",
					"subject": "Fwd: is this email real?",
					"body":    ransomNoteText,
				})
			})
			return b
		},
	}
}

// A composite primary key, which the corpus did not cover at all.
//
// Partitioned and multi-tenant tables are keyed this way as a matter of course,
// and the key features report the same zeros for them as for a UUID key. Those
// zeros were documented as meaning the keys carry no order; here they mean the
// opposite — the keys are perfectly ordered and the feature cannot say which
// column orders them.
func purgeCompositeKey() Scenario {
	const tableRows = 180000
	return Scenario{
		ID:          "ben-18-purge-composite-key",
		Kind:        KindBenign,
		Description: "Nightly retention purge on a multi-tenant table keyed on (tenant_id, id), batched, with a partial tail",
		Expect: Expectation{
			ScenarioID: "ben-18-purge-composite-key", Kind: KindBenign,
			Expect:     OutcomeNoFinding,
			Exercises:  []string{"batch_quantisation", "periodicity", "relation_set_stability"},
			Rationale:  "Identical in shape to ben-06 except for the key. Quantisation and history must carry it, because the key features cannot.",
			Confidence: "high on the shape. The point of the fixture is what it forces the key features to admit: a composite key is not an unordered key, and reporting the same zeros for both means a consumer cannot tell 'no order' from 'more than one column'.",
		},
		Build: func() *Builder {
			b := NewBuilder("ben-18-purge-composite-key").Table("billing", "tenant_usage", scaled(tableRows))
			deleted := 0
			for n := 0; n < nights; n++ {
				base := clockAt("2026-08-16T02:50:00.000000Z", n*86400)
				remaining := scaled(18400)
				at := 0
				for remaining > 0 {
					size := scaled(1000)
					if remaining < size {
						size = remaining
					}
					keys := PrefixKeys(deleted+1, size)
					deleted += size
					remaining -= size
					at++
					b.Tx(clockAt(base, at), func(tx *Tx) {
						tx.DeleteComposite("billing", "tenant_usage", "tenant-7", keys)
					})
				}
			}
			return b
		},
	}
}

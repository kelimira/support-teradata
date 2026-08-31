# Quell — brief for an independent code review

Written 2026-08-30, for a reviewer with no prior context. Read this, then the
code. Everything here is checkable against the repository; where it is not, it
says so.

---

## 1. What Quell is, and what it is not

> For one PostgreSQL database, produce a defensible record of every large deletion
> — how many rows, which tables, what proportion of each table, when it began, and
> whether it matches that database's known-legitimate bulk patterns.

It is a **recorder with a discriminator**, not a detector. Every bulk deletion
gets a record; only some get a finding.

**Two facts that decide what "correct" means here.**

**It is design work with a reference implementation that proves it.** Elastio's
product team productizes it. So the design must be complete enough to build from,
and the implementation complete enough to prove the design works — and no more.
Scaling, hardening, throughput and HA are theirs. Judge "is this enough?" against
that, not against a product.

**It is a monitor, not an evidence chain.** Greg Aligiannis (Elastio, product
owner) confirmed on 2026-08-30: *"They are investigating an alert."* A customer
acting on a finding is investigating, not selecting a restore point. That makes a
bounded, **reported** gap acceptable — and makes silence load-bearing: it has to
mean *nothing happened*, never *we were blind*.

The stronger evidence-chain reading is deliberately kept alive as an optional
design (§7), because the durability machinery it needs already exists and costs
nothing to keep.

**Explicitly out of scope**: multi-category detection (exfiltration, insider
misuse, posture drift), file-level encryption detection, attribution as a product,
automated response, restoration, backup certification, MySQL.

---

## 2. Shape of the system

Nine stages, in order. Everything above `internal/source` is engine-neutral.

```
PostgreSQL --> replication --> pgoutput --> evidence --> ledger --> pipeline
                (socket)      (decode)    (envelope)  (durable)  (ack rule)
                                                                     |
                              features <-- enrich <-- (window of envelopes)
                                 |
                              rules --> finding --> signal / report / UI
```

| package | lines | test lines | what it is |
|---|---|---|---|
| `internal/evidence` | 700 | 946 | The engine-neutral record of one committed transaction. Nothing here may be PostgreSQL-specific |
| `internal/pgoutput` | 1228 | 2434 | PostgreSQL's native logical replication protocol, decoded |
| `internal/replication` | 588 | 1880 | The only package that opens a socket |
| `internal/ledger` | 755 | 601 | Durable record of accepted evidence; file and memory implementations share one conformance suite |
| `internal/pipeline` | 174 | 1156 | Joins source to ledger and decides when a source may acknowledge. 174 lines, 1156 of tests — that ratio is the point |
| `internal/features` | 1201 | 1312 | What a window of transactions did. No thresholds, no verdicts |
| `internal/enrich` | 229 | 291 | Table sizes, so a row count has a denominator |
| `internal/rules` | 1069 | 1600 | Features to a finding, or to a recorded reason for not producing one |
| `internal/signal` | 148 | 173 | The seam to Elastio's platform |
| `internal/retention` | 491 | 1250 | What a replication slot is costing the database |
| `internal/supervisor` | 280 | 711 | Keeps a source running across ordinary database failures |
| `internal/corpus` | 2654 | 1514 | 24 labelled scenarios, benign and malicious together |
| `internal/replay` | 192 | 328 | Deterministic replay; a `Result` contains no wall-clock value |
| `internal/boundary` | 322 | 332 | Measures how well an estimator locates where an attack began |
| `internal/declared` | 250 | 269 | Job matching by description. **Zero production importers** — see §6 |
| `internal/bus` | 1106 | 1026 | The wire format shared with the dbwatch platform |
| `internal/capture` | 905 | 1088 | A measurement instrument, not the connector: reads `test_decoding` text |

135 Go files, 507 test functions, 24 corpus scenarios, 8 commands.

---

## 3. The invariants

From `CLAUDE.md`. A change that breaks one of these is wrong even if the tests
pass, and several exist because they were broken once and measured.

1. **Commit time governs ordering and windows. Never `time.Now()`.**
2. **Unknown actor stays null.** Never backfilled with the replication account.
3. **`logical_id` is stable** across serialization, restart and replay.
4. **Acknowledge only after durable acceptance.** Never on receipt, never on
   hand-off to a channel.
5. **Single writer per source.** Parallelism across sources, never within one.
6. **Evidence is never silently dropped.** No bounded buffer may evict a record.
7. **A suppressed finding still explains itself.**
8. **A row count without a denominator is not a signal.**
9. **A scenario cannot destroy rows a relation does not hold.**

**A recurring discipline worth knowing before reading any verdict code: three
states, never two.** Absent, observed-to-be-nothing, and a value are different
things. It appears in the actor field, in `Check.Applied` ("a check that could not
run is not a check that passed"), in `Config.SizesAreCounts` ("silence is a claim
about a proportion"), and in the size-known flags. Most of the subtle bugs this
codebase has recorded were a three-state fact collapsed into a boolean.

---

## 4. What changed most recently — review this hardest

Three merged pull requests, all 2026-08-30. These are the newest and least
weathered code in the repository.

### PR #186 — a declared per-table limit (`internal/rules`)

**Why.** Proportion needs a table size the replication stream cannot supply.
Measured across twenty captures of real traffic, proportion was **not computable
on a single one of them** without a catalog read. So on a relation nobody sized,
the honest verdict is `UNDECIDABLE` — and that is most relations.

A limit the customer declares needs no denominator, because they supplied the
number. `Config.Limits` maps `schema.table` to the most rows they expect removed
in one analysis window. `quell -limits <file>`.

Demonstrated on `testdata/corpus/ben-08-purge-unbatched.ndjson`, where
`billing.usage_events` loses 8000 rows and no size is known. With no limit the
verdict is `UNDECIDABLE`. With `{"billing.usage_events": 500}` it is:

```
FINDING  [severity high]
8000 rows deleted, and billing.usage_events removed 8000 against a declared limit of 500
```

Four properties, each of which cost something:
- It **raises, never suppresses** — one relation inside its limit is not evidence
  that a relation without one is fine.
- It **judges only relations that were not repopulated** — a reload removes and
  replaces, and this file already produced a verdict that took its severity from a
  relation it had just finished explaining.
- It **subtracts churn** — rows created and destroyed in the same window were
  never stored data.
- It **cannot bound a truncate**, and says so rather than staying silent.

`Check.Raises` was added for this discriminator alone: every other check explains
destruction away, so the report's vocabulary was a suppressor's, and a relation
that removed 8000 rows against a limit of 500 rendered as `not matched`.

### PR #187 — the platform signal (`internal/signal`)

Translates a finding into the shape Elastio's scoring layer consumes: 148 lines,
no score, no decay, no threshold, no incident. `quell -signal <file>`.

- **Silence produces no signal and no file** — a file that always has content makes
  "no signal" indistinguishable from "the run did not happen".
- **Undecidable produces an INFO signal**, not silence.
- **Confidence is derived**: the proportion coverage the verdict rests on, or `1`
  where a declared limit decided it.
- **The evidence survives whole** — a composite would flatten three check states
  into one weight.

### PR #188 — coverage gap reporting (`cmd/quell-stream`)

`wal_status = lost` and a vanished slot now print `COVERAGE GAP` and say silence
from this source is no longer evidence that nothing happened. Healthy slots stay a
cost report.

---

## 5. How this codebase tests, and where that leaves gaps

**Mutation testing is the standard, and it has earned it.** On the three PRs
above, mutations found two tests that passed for the wrong reason: one exercised
the suppression path rather than the guard it was written for, and one boundary
(`removed == limit`) was untested entirely.

**One trap a reviewer should know about**: a mutation that stops the code
compiling is a typo, not a kill. Deleting a `sort.Strings` call left an import
unused, failed to build, and looked caught — while *reversing* the sort compiled
and **passed**, because every test used a single relation where ordering cannot
show.

**The corpus** grades benign and malicious scenarios together and reports them
together, because a clean benign run proves nothing without the malicious run
beside it. `make rules`.

**Determinism is a fitness function**: identical evidence plus an identical ruleset
produces a byte-identical result. `internal/replay`'s `Result` contains no
wall-clock value of any kind.

---

## 6. Known weaknesses — confirm or refute these, do not rediscover them

Stated so a reviewer's time goes on what we have not seen.

- **The analysis window has no fixed duration.** `features.Compute` analyses
  whatever the caller passes; in `quell-stream` that is everything since the last
  ledger position. So a "per window" limit means different things for a
  one-minute and a one-day run. The example in §4 is an instance: those 8000 rows
  arrive across four transactions spanning **2026-08-16 to 2026-08-19**, so the
  limit of 500 is being applied to four days of activity, not to a window anyone
  chose. `Observed.FirstDestructive`/`LastDestructive` carry commit times, so a
  real rate is computable. **Accepted for now, knowingly.**
- **`internal/declared` has zero production importers.** 250 lines, tested,
  connected to nothing. It matches whole jobs by description, which is a
  different mechanism from the per-table limit. Either finish it or delete it.
- **Memory is bounded by the window, not the transaction.** `features.Compute`
  takes a whole window and `deletedKeys`/`refilledKeys` hold every deleted key
  across it. Public documents say "a very large transaction is held whole in
  memory"; the tight bound is the window.
- **Attribution is absent by design.** The actor is null and reported unknown.
- **One detector.** The correlation half of Elastio's architecture — nine
  detectors, a decaying composite — is **unexercised**. The MVP validates the
  discrimination claim and says nothing about scoring behaviour at volume.
- **No false-positive rate has been published.** The corpus is labelled and the
  harness has a positive control, but no confusion matrix is claimed.

---

## 7. The optional design we are deliberately keeping

Greg answered *monitor*. We kept the stronger rule anyway, because it already
exists and costs nothing:

> **A source may never acknowledge a position whose evidence is not durably
> accepted.** (`internal/pipeline`)

Elastio's own architecture acknowledges at a commit boundary, which is weaker: a
position can advance once a commit is *published*, to a bus whose persistence
their document leaves as "a deployment decision".

For a monitor a bounded reported gap is fine. For an **evidence chain** — where the
record is what you restore from and defend an audit with — a silent gap is fatal,
because a record with holes looks complete. That is the same failure Quell exists
to fix: Elastio's own scan reports *clean* on a snapshot containing a mass
deletion.

**We hold the stronger rule so the evidence-chain option stays open.** A reviewer
should judge whether the code actually delivers it, not whether it is needed.

---

## 8. What we would like from this review

**Prime for a defect class rather than asking for bugs.** The classes this
codebase has actually produced: a three-state fact collapsed into a boolean; a
verdict taking its severity from a relation it had just finished explaining; a
check that could not fire reported as a check that passed; a number presented
without the denominator it rests on.

**Recompute every documented number independently.** A wrong figure in a design
document is the most serious finding available, because the document is what
people act on. The figures here: 20 captures, 24 scenarios, 507 test functions,
135 Go files, the package line counts in §2, and "8000 rows, limit 500" in §4.

**Say which mutations would survive.** Name them specifically for the code in §4.
A mutation that fails to compile does not count.

**Do not pad.** State clean categories explicitly — an honest "nothing here" is
more useful than a filler list, and a padded list buries the real finding.

**Separate CONFIRMED from SUSPECTED**, where confirmed means you read the line.
**Quote the exact line you are objecting to.** In the review cycle that produced
this code, three of five factual objections were wrong, and every one of them was
reconstructed from memory rather than read from the source.

---

## 9. Where to start

`docs/MVP-DESIGN.md` §1 for the claim. `CLAUDE.md` for the invariants and the
working agreement. `docs/MVP-REQUIREMENTS.md` for what was decided against
Elastio's architecture document and why. Then `internal/rules/rules.go`, which is
where the product's judgement lives and where most of the recorded mistakes were
made.

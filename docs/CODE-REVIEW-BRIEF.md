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
| `internal/evidence` | 992 | 997 | The engine-neutral record of one committed transaction. Nothing here may be PostgreSQL-specific |
| `internal/pgoutput` | 1528 | 2836 | PostgreSQL's native logical replication protocol, decoded |
| `internal/replication` | 937 | 2764 | The only package that opens a socket |
| `internal/ledger` | 1092 | 1006 | Durable record of accepted evidence; file and memory implementations share one conformance suite |
| `internal/pipeline` | 174 | 1156 | Joins source to ledger and decides when a source may acknowledge. 174 lines, 1156 of tests — that ratio is the point |
| `internal/features` | 1515 | 1609 | What a window of transactions did. No thresholds, no verdicts |
| `internal/enrich` | 229 | 291 | Table sizes, so a row count has a denominator |
| `internal/rules` | 2653 | 3567 | Features to a finding, or to a recorded reason for not producing one |
| `internal/signal` | 214 | 190 | The seam to Elastio's platform |
| `internal/retention` | 511 | 1311 | What a replication slot is costing the database |
| `internal/supervisor` | 280 | 711 | Keeps a source running across ordinary database failures |
| `internal/corpus` | 2804 | 1902 | 27 labelled scenarios, benign and malicious together |
| `internal/replay` | 192 | 328 | Deterministic replay; a `Result` contains no wall-clock value |
| `internal/bus` | 1106 | 1026 | The wire format shared with the dbwatch platform |
| `internal/source` | 73 | 0 | The interface a source satisfies, and nothing else. Its two implementations are nested packages with their own tests |
| `internal/capture` | 905 | 1088 | A measurement instrument, not the connector: reads `test_decoding` text |
| `internal/window` | 213 | 398 | Where one judged run of a stream that never ends closes and the next begins; cut on commit time. The corpus baseline under the default policy is a gate |
| `internal/judge` | 185 | 552 | One window in, findings out; no clock, no connection |
| `internal/minimize` | 154 | 315 | Row contents removed before the ledger; every finding provably identical with and without it |
| `internal/coverage` | 127 | 132 | A lost or missing slot as a finding, worded for a customer |
| `internal/sizes` | 119 | 78 | `pg_class.reltuples` per published relation, and when PostgreSQL last computed it; -1 is absent, never zero |
| `internal/windower` | 948 | 1359 | The ledger becomes judged windows; holds nothing a restart cannot rebuild, except a small log of what judged windows removed, kept beside the ledger so a stale size estimate is not read as a loss, and the learned profile (rules §6.7.2) |
| `internal/protocol` | 342 | 0 | `api/agent/openapi.yaml` as Go types; the JSON names are the contract. No logic to test |
| `internal/agent` | 2914 | 3645 | The forever loop: stream, judge, heartbeat, observe, and the rule that the slot follows the server's acceptance |
| `internal/sizing` | 86 | 52 | The arithmetic between a task's memory and the largest transaction held whole; one place, so the budget and the recommendation cannot disagree |
| `internal/limits` | 262 | 198 | The memory and CPU the agent was given: its cgroup, the cgroups above it, or the ECS task metadata, because a Fargate task's limit is not in the container's own cgroup |
| `internal/ed` | 347 | 504 | Elastio's encryption detector, called over its published gRPC contract the way the data plane calls it; the protobuf is hand-encoded, so the contract test runs against the real image |
| `internal/content` | 992 | 746 | The values a window rewrote, gathered for the encryption detector: two gates, decoding, and in the agent a bounded in-memory sample taken before minimising. Nothing here reaches the ledger; only the verdict leaves |
| `internal/edscan` | 549 | 414 | The engine seam and the scan loop: paced, read-only reads feed complete bounded chunks into the existing ED analyzer. PostgreSQL is one engine behind it |
| `internal/edscan/teradata` | 641 | 919 | The Teradata engine for the on-demand scan: catalog discovery, per-table reads under an ACCESS lock, and the one statement guard. The only importer of the Teradata driver |

| `internal/scanfixture` | 25 | 0 | Paired intact and damaged stored-value fixtures shared by the lab tool and live detector tests |
| `internal/serverdb` | 259 | 103 | Same-server discovery, permission checks and identity-bound managed replication resources |

254 Go files, 873 test functions, 27 corpus scenarios, 11 commands. Every figure in this section is recomputed by
`TestTheCodeReviewBriefIsCurrent`, including each row of the table above — they
were stale when round 4 checked them, and the gate that kept the other documents
honest had never read this one.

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

Stated so a reviewer's time goes on what we have not seen. An outside review on
2026-08-30 added most of this section; what it found is marked.

**Open, and needing a product decision (do not treat as oversights):**

- **The analysis window has no fixed duration.** `features.Compute` analyses
  whatever the caller passes; in `quell-stream` that is everything since the last
  ledger position, and the window closes on database-wide idle (`-idle`, default
  2s). Two consequences follow: a continuously busy database may never close a
  window, and a "per window" limit means different things for a one-minute and a
  one-day run. The example in §4 is an instance — those 8000 rows arrive across
  four transactions spanning **2026-08-16 to 2026-08-19**, so a limit of 500 is
  applied to four days nobody chose.
- **The declared limit therefore has no settled unit.** Per committed transaction
  and per fixed duration are both defensible; the code implements neither, and
  refill/churn currently take precedence over the customer's own ceiling.
- **`confidence` cannot express partial coverage.** `ProportionKnown` is
  `resolved == len(destroyed)` and `ProportionCoverage` is
  `resolved / len(destroyed)` — the same two numbers. So known implies coverage
  of exactly 1, and `confidence()` can only ever return 1 or 0. The documented
  contract, "the share of destruction we could judge", is unreachable for any
  fractional value, and the test that appears to cover it constructs a state
  `features.Compute` cannot produce.
- **Four verdicts emit no signal**: `suppressed`, `below_threshold`,
  `no_destruction`, `observation_with_gap`. The first two are the threshold and
  the suppressor the README once said did not exist; the last is destruction seen
  through a coverage gap, which is where silence is least safe.
- **The M2 exit gate is not met.** It reads "findings on every malicious
  scenario, none on the benign set, boundary error within one transaction". The
  corpus does not meet it: there is a named accepted false positive, several
  false negatives, and no boundary estimator wired into a finding. The gate and
  the completion claim need to be reconciled in one direction or the other.

  **The numbers deliberately live in one place**, `docs/design/rules.md` 6.8,
  and `make rules` prints them. This document restated them and went stale three
  rounds running, each time caught by a reader rather than a gate, and each time
  fixed by adding one more number to the gate. Restating a measurement made
  somewhere else is the defect; a pointer cannot drift.
- **`-source` is optional and stamped, not derived.** An empty source yields an
  empty correlation key, and mixed-source input is merged rather than refused.

**Structural, and accepted:**

- **`internal/declared` and `internal/boundary` are gone.** Both had zero
  production importers and were deleted on 2026-09-01; the per-table limit is
  the mechanism the MVP uses, and the boundary measurement stands as a record
  in `docs/design/features.md`.
- **Memory is bounded by the window, not the transaction.** `features.Compute`
  takes a whole window and `deletedKeys`/`refilledKeys` hold every deleted key
  across it. Public documents say "a very large transaction is held whole in
  memory"; the tight bound is the window.
- **Attribution is absent by design.** The actor is null and reported unknown.
- **No correlation.** Three detectors and a coverage-gap signal, each standing
  alone; the correlation half of Elastio's architecture — many detectors, a
  decaying composite — is **unexercised**. The MVP validates the discrimination
  claim and says nothing about scoring behaviour at volume.
- **No false-positive rate has been published.** The corpus is labelled and the
  harness has a positive control, but no confusion matrix is claimed.
- **The 20 real captures cited in these documents are not in the repository.**
  They cannot be reproduced from what is published, so they support a design
  argument and not a false-positive claim.

**Closed by the same review, with tests that kill the corresponding mutation:**

- Retention was consulted only after capture SUCCEEDED — so a vanished slot,
  which fails during `START_REPLICATION`, could never reach the report written
  to explain a vanished slot. It is now consulted on the failure path too.
- The coverage-gap report sat inside the `-quiet` branch, which made the
  scripted deployment the blindest one. `-quiet` now suppresses progress only.
- A run that emitted no signal left the previous run's signal file in place, so
  a consumer polling a fixed path read a stale alert as current.
- `-signal` had no test at any level: removing the call from `main` left every
  test green.
- `quell-stream` could capture a transaction `quell` then refused to read, and
  the error named an option no flag exposed. `-max-transaction-bytes` exposes it.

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
people act on. The figures here: 20 captures, 27 scenarios, 873 test functions,
254 Go files, the package line counts in §2, and "8000 rows, limit 500" in §4.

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

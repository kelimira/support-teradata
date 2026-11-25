# Quell MVP — design

> **Status:** design proposal, 2026-08-19
> **Architecture:** [`ARCHITECTURE.md`](ARCHITECTURE.md) — the picture and the stage contracts
> **Working agreement:** [`../CLAUDE.md`](../CLAUDE.md) — invariants, definition of done, conventions
>
> This document carries the reasoning. Where it and the architecture document
> disagree, this one is the source of truth.
>
> **It is a spine.** §6 and §8 index a document per pipeline stage under
> [`design/`](design). Each stage document holds both its design and the
> measurements that justify it, because a figure about a feature belongs beside
> the feature rather than in a separate findings pile that can drift away from it.
> **Section numbers did not change in the split**, so every reference from the
> code and from the other documents still resolves.
---

## 1 The claim

One sentence, and the whole design serves it:

> **For one PostgreSQL database, Quell produces a defensible record of every large
> deletion — how many rows, which tables, what proportion of each table, when it
> began, and whether it matches that database's known-legitimate bulk patterns.**

> **Onset is not delivered.** Two estimators were built and both failed their own
> harness: the naive one is spurious on 11 of 15 graded scenarios, the threshold one
> is late. Neither is wired into a finding, and `rules.Observed` says so in the
> output — it reports where destruction was *seen*, not where it began. The sentence
> above is the ambition; the recovery boundary is M4 and it is not built. Keeping,
> softening or dropping the claim is a product decision, not an engineering one.


Note the shape. This is a **recorder with a discriminator**, not a detector. Every
bulk deletion produces a record; only some produce a finding. That distinction is
load-bearing and Section 4 explains why.

### 1.1 Why this scope

Three independent pieces of evidence converge on it:

| Evidence | Source |
|---|---|
| "Sudden drops in row or table counts" is the **first** signal a funded competitor lists for database ransomware detection | Eon, 2026 |
| Elastio's own scanning does **not** detect a large table deletion | **Measured, 2026-08-20** — see §1.1.1 |
| The write-ahead log counts the committed row-level `DELETE` changes it carries **exactly** — no model, no heuristic, no entropy guess. It does not carry a removed-row count for `TRUNCATE`, a table size for proportion, or destructive DDL | PostgreSQL logical replication protocol |

A validated signal, a **measured** coverage gap, and telemetry that can prove it
precisely. That is a better-evidenced MVP than the four-category scope in `MVP.md`,
and narrower than MVP-D in the gaps document.

#### 1.1.1 The false clean, measured

The middle row was an assumption until 2026-08-20, and it was the load-bearing
one: if existing file-level scanning already caught a mass deletion, the entire
scope is redundant. It has now been tested rather than argued.

**Method.** Two PostgreSQL snapshots were taken, one before and one after a mass
deletion, and both were submitted to Elastio's own scan.

**Result.** The scan reported **clean**. It did not detect the deletion.

That is the false clean, demonstrated on the actual product rather than reasoned
from how file scanners work. The mechanism is the one §1.1 assumed: a logical
deletion leaves the database files structurally valid and unencrypted, so there is
no entropy anomaly, no corrupted header and no ransom note for a file scanner to
find. The snapshot is scored clean, and — this is the part that matters for the
product — it therefore *qualifies as a proven clean recovery point while containing
the damage*.

**Why this specific result is worth more than the reasoning it replaces.** A
coverage gap argued from first principles invites the answer "your model of our
scanner is wrong." A coverage gap measured on the vendor's own scan does not.

**What is deliberately not recorded here, because it was not measured.** A claim
this load-bearing should carry its parameters, and these are unknown to this
document:

- the size of the deletion, and what proportion of the table it removed
- which Elastio scan path was exercised (Deep File Inspection, Hunt, or another)
- the product version and whether the scan was hosted or on-premises
- whether a *smaller* deletion was also tested, which would establish where the
  detection floor sits rather than only that one point is above it

Until those are filled in, the defensible statement is the narrow one: **one mass
deletion, on one pair of snapshots, was not detected.** That is sufficient to
justify the scope and insufficient to characterise the gap's boundaries. Anyone
repeating this externally should say the narrow version.

### 1.2 What this MVP is not

- Not multi-category. Exfiltration, insider misuse and posture drift are out.
- Not a detector for file-level encryption. The engine must be running and
  committing for Quell to see anything at all.
- Not an attribution product. Actor is best-effort and reported as unknown when it
  is unknown.
- Not automated response, restoration, or backup certification.
- Not MySQL yet. See Section 9.

---

## 2 Design principle: the simplest thing that can evolve

The prototype is distributed by default — four process modes, Redis for transport
and state, twenty-five detectors, a separate platform database. That shape is why
it cannot be tested, and it was chosen before anything needed it.

This design inverts that. **Build the seam now; put the simplest possible
implementation behind it.** A seam is cheap to add early and expensive to retrofit.
An implementation is cheap to replace at any time.

| Decision | MVP | The seam that lets it grow | Add it when |
|---|---|---|---|
| **Process topology** | Specified as one binary; the reference path is **two commands**, `quell-stream` capturing and `quell` analysing | Stages are already separable functions | A network zone actually requires a split collector |
| **Transport** | An in-process channel | The pipeline consumes an iterator of envelopes | A second process exists |
| **Redis** | **None** | State lives behind a `StateStore` interface | Multi-process state is genuinely needed |
| **Ledger** | Append-only NDJSON, single file, fsynced before acceptance returns (specified as SQLite; changed during implementation) | `Ledger` interface | A partner needs shared access, retention scale, or existing Postgres operations |
| **Detector framework** | One rule family, plain functions | Features and rules are data, not code | A second family exists — and it will be data plus a small function, not a plugin registry |
| **Discriminators** | Two: proportion, delete-then-refill | All five are features in the same shape | The corpus shows the other three are needed |
| **Attribution** | Fields in the schema, always null | Enrichment is a separate stage | M3, when there is a live connection to sample |
| **Output** | JSON plus a CLI report | The finding is a versioned struct | A partner asks for a UI |

Two rules keep this honest:

1. **A seam with one implementation is fine. A seam with zero implementations is
   speculation.** Do not add an interface for a thing that does not exist yet.
2. **If removing a component does not fail a test, remove the component.** The
   twenty-five detectors, Redis, and the four process modes all pass that test
   today.

Redis deserves a specific note, because it is the largest deletion. In the
prototype it is transport *and* window state. For a single source with a single
writer, transport is a channel and window state is a map. Redis was solving
multi-process coordination that this MVP does not have. It returns the moment a
second process does — behind the `StateStore` interface, which is the only thing
worth building now.

---

## 3 What makes this hard (and it is not the detection)

Detecting a large deletion is trivial. Counting rows in a window and comparing to a
threshold is roughly forty lines of code, and the existing prototype already does
it. It fires constantly, because every one of these is also "a large deletion":

| Legitimate pattern | Why it looks identical to an attack |
|---|---|
| Nightly retention purge | Millions of rows removed on a schedule |
| Quarterly partition drop | An entire table's worth of data disappears |
| **GDPR / right-to-erasure sweep** | **Targeted, multi-table, high-value rows — semantically identical to targeted destruction** |
| ETL truncate-and-reload | Table emptied completely, then refilled |
| Migration or backfill | Bulk rewrite across a whole table |
| Test-data reseed | Delete everything, insert everything |
| Soft-delete to hard-delete sweep | Bulk removal of previously flagged rows |

**The product is the discrimination. The detection is a prerequisite for it.**

Any design that treats "find big deletes" as the goal will reproduce the
prototype's behaviour with better code. Section 6.4 is where the actual work is.

---

## 4 Recorder first, detector second

Every bulk deletion writes an evidence record. A subset also raises a finding.

This is not a stylistic preference. It has four consequences that matter:

1. **The record is always correct.** It reports observed facts — rows, tables,
   proportion, positions, timing. Intent is a separate, fallible judgement layered
   on top. A mis-ranked deletion is a bad sort order, not a wrong answer.
2. **The recovery boundary exists whether or not detection fires.** That is the
   value Elastio consumes, and it must not depend on threshold tuning.
3. **The ledger outlives the detectors.** Rules will be rewritten several times.
   The evidence contract will not be, because retrofitting it is brutal.
4. **A finding can be re-derived.** Same evidence plus same ruleset version yields
   the same finding, which is what makes it auditable and testable.

---

## 5 Pipeline

Named, separable stages. The pattern is deliberately the one AgentShield uses: each
stage is independently testable, and a new signal is a new feature plus a new rule,
never a new stage.

```text
PostgreSQL  (pgoutput logical replication; the slot is Quell's)
     |
 [1] decode        bytes  ->  evidence.Envelope             engine-specific   quell-stream
     |
 [2] ledger        durable, idempotent, append-only.        engine-neutral    quell-stream
     |             The position is acknowledged only after
     |             this returns.  On the bus path the same
     |             envelopes go out via quell-publish ->
     |             Redis Streams -> quell -bus, into a
     |             second ledger.
 [3] enrich        table size, so a count has a denominator engine-neutral    quell
     |
 [4] features      per-transaction and per-window           engine-neutral    quell
     |
 [5] detectors     bulk deletion . bulk overwrite . bulk    engine-neutral    quell
     |             copy, each against the customer's
     |             declared ceiling for that table
 [6] finding       one per detector: verdict, evidence,     engine-neutral    quell
                   every check with its reason; a signal
                   for the platform per finding
```

**The extensibility test for this design:** adding any of Eon's remaining three
signals must require changes only in stages 3–5. If adding schema-change detection
forces a change to the envelope or the ledger, the contract is wrong. Section 9
checks each roadmap item against this test.

Only stage 1 and the adapters in stage 3 are PostgreSQL-specific. That is what makes
MySQL a connector project rather than a second product.

---
## 6 The pieces

Each stage's design lives with the measurements that justify it, because a figure
about a feature belongs beside the feature. Section numbers are unchanged by the
split, so a reference to §6.4.1 or §8.2.2 from the code or from another document
still resolves.

| Sections | Document | What it carries |
|---|---|---|
| §6.1, §6.2 | [`design/evidence.md`](design/evidence.md) | The transaction envelope contract, and the ledger behind it |
| §6.3 | [`design/enrichment.md`](design/enrichment.md) | The denominator, and data that left without leaving evidence |
| §6.4, §6.9 | [`design/features.md`](design/features.md) | The measures, what the corpus measured about them, the recovery boundary, and the evidence on learned baselines |
| §6.5, §6.6, §6.8 | [`design/rules.md`](design/rules.md) | Rules, the finding, and M2's exit gate as graded |
| §6.7 | [`design/concurrency.md`](design/concurrency.md) | What may run in parallel and what may not |
| §8 | [`design/testing.md`](design/testing.md) | Fitness function, corpus discipline, and what a capture can establish |
| §12 | [`design/integration.md`](design/integration.md) | How Quell runs inside the dbwatch platform: the event bus, signals not verdicts, and the bus properties that were verified rather than assumed |
| — | [`design/agent.md`](design/agent.md) | The customer-side agent: why the protocol is the windower's store surface, and the acknowledgement rule that differs from `quell-stream`'s |

## 7 Build now versus defer

The split is **irreversible versus reversible**, not important versus unimportant.

**Build now — brutal to retrofit:**

- The envelope contract and `logical_id` scheme
- Identity fields in the schema, even while attribution is best-effort
- Determinism: injectable clock, in-memory state store, byte-stable output
- Commit-order semantics and the single-writer constraint
- Acknowledgement-after-durable-acceptance
- Restart and recovery correctness
- The replay harness and fixture corpus

**Defer — cheap to add once the above exist:**

- Horizontal scaling (partition by source now; that is the whole preparation)
- High availability and multi-region
- Storage backend changes (keep behind the interface)
- Throughput optimization beyond the first design partner's actual write rate
- A production UI

Building enterprise scaling before the claim is validated is exactly the up-front
design this project cannot afford. Building the evidence contract and the test
harness late is the mistake that costs a rewrite.

---

## 8 Test framework

Moved to [`design/testing.md`](design/testing.md), which carries §8.1 the fitness
function, §8.2 corpus discipline, §8.2.1 why the benign half should be captured
rather than authored, §8.2.2 what comparing a capture against the corpus can and
cannot establish, §8.3 the corpus itself and §8.4 what lies beyond it.

The heading is kept here so the numbering stays contiguous: a reader scanning
this document should not have to wonder whether §8 was deleted or moved.

---

## 9 Roadmap

Each item is checked against the Section 5 extensibility test: does it change only
stages 3–5?

| Order | Capability | Eon signal | What it needs | Extensibility test |
|---|---|---|---|---|
| **MVP** | Bulk deletion and truncation | Sudden drops in row or table counts | Nothing beyond the pipeline | — |
| **1** | **Ransom-note detection** | Ransomware notes embedded within stored datasets | Content matching on inserted values, plus an evidence policy | **Passes** — a feature and a rule |
| **2** | Schema change and table disappearance | Unexpected schema changes | Catalog polling on the monitoring connection | **Passes** — an enrichment adapter |
| **3** | Bulk overwrite / cardinality shift | Cardinality shifts caused by encrypted values | `REPLICA IDENTITY FULL` on monitored tables | **Passes** — a feature, gated on customer consent |
| **4** | MySQL | — | A second decoder | **Passes** — stage 1 only |

### 9.1 Ransom-note detection is the highest-value next item, not the fourth

It is listed first in the roadmap deliberately, and it is worth understanding why it
outranks the other three.

**It is the signal that resolves the discrimination problem.** Section 3 is an
argument that bulk deletion always carries legitimate confounders. Ransom-note
insertion carries none. No retention purge, no erasure sweep and no ETL reload has
ever inserted a payment address. The composite —

> a large deletion, followed within the same window by inserts into a new,
> tiny table whose text contains payment or contact markers

— is close to zero-false-positive, and it converts "suspected destructive mutation"
into a **confirmed ransomware finding**. That is also what justifies the word
"ransomware" in the solution brief with evidence rather than as a category label.

**It costs almost nothing to build.** The shape is: a relation not previously seen
in the stream, a very small row count, and text values matching markers — payment
addresses, `.onion` URLs, contact addresses, and recovery/payment vocabulary. It is
a feature and a rule.

**And it needs no customer configuration.** This is the part worth noticing:
`REPLICA IDENTITY` governs *old* values on update and delete. **Insert messages
always carry the new tuple.** So unlike bulk-overwrite detection, ransom-note
detection works on a default PostgreSQL configuration with no write-volume cost and
nothing to negotiate with the customer's DBA team.

One design constraint attaches to it. Matching content means inspecting customer
data, so: match in-stream, retain the matched pattern identifier and a bounded
redacted excerpt, never the full row, and make the whole feature explicitly
switchable. That respects the evidence policy and keeps the capability honest.

### 9.2 MySQL

Second engine, not a second product, provided the envelope stays engine-neutral.

Row-based binary logging supplies committed inserts, updates and deletes with
before and after images, transaction boundaries and commit timestamps, which maps
onto the same envelope. Two differences are worth planning around:

- **Schema changes are visible.** MySQL carries data-definition statements in the
  binary log, which PostgreSQL does not replicate. Roadmap item 2 is therefore
  *cheaper* on MySQL than on PostgreSQL — MySQL is not merely parity, it is where
  the schema-change signal becomes close to free.
- **Attribution is the same problem.** The binary log does not carry the user
  either. The analogue of the `pg_stat_activity` correlation is polling
  `performance_schema`, and the table-size denominator comes from
  `information_schema`.

The existing prototype has a MySQL connector, but it is unvalidated and its local
setup is incomplete. Treat it as a starting point for stage 1, not as working
coverage.

---

## 10 Milestones and exit gates

| Milestone | Contents | Exit gate | Needs a database? |
|---|---|---|---|
| **M1 — Contract and harness** | Envelope, ledger schema, replay harness, the fixture corpus (27 scenarios: 13 benign, 14 malicious) | Replay is byte-stable; duplicate delivery yields one logical record | **No** |
| **M2 — Discrimination** | Features, the detectors, the discriminators that survived measurement | **Measured, and not the gate as first written** — see below | **No** |
| **M3 — Live ingest** | Real `pgoutput` decoder, durable acknowledgement, enrichment, health | Fault matrix passes; no loss or logical duplication; slot-retention valve fires | **Yes** |
| **M4 — Recovery brief** | Backup metadata correlation, candidate recovery point | Fixture with backup metadata selects the expected pre-boundary candidate | Yes |

M1 and M2 need no database at all, which is what allows evaluation and connector
work to proceed in parallel rather than in series.

**M2, as measured, replacing the gate above (2026-09-01).** The gate as first
written — every malicious scenario found, no benign one reported, onset within
one transaction — was not met, and it is withdrawn here rather than left
standing. What the corpus measures is pinned by two ratchet tests in
`internal/rules/corpus_test.go`, and those constants, not this page, are the
record:

- `measuredTruePositives` — the true-positive floor. The test fails if the
  count falls, and demands the published figures move if it rises.
- `TestTheBenignSignalMixIsKnown` — the benign mix (HIGH / MEDIUM / INFO /
  silent), with the one benign HIGH, `ben-14-test-data-reseed`, accepted and
  named rather than counted.

The figures themselves, the three malicious scenarios not caught, and why the
one false positive was accepted are in [`design/rules.md`](design/rules.md)
§6.8. The boundary error — "within one transaction" — is not delivered: both
estimators failed their harness ([`design/features.md`](design/features.md)),
and the product no longer claims onset. The customer's declared ceiling, which
the demo leads with, is not yet graded by the corpus at all
([`NEXT.md`](NEXT.md)).

**M2 was the decision point**, and the decision was taken: the corpus shows
bulk deletion *can* be separated from routine database operations at the
measured rate, without a decoder having been written first — which is what the
milestone was for.

---

## 11 Open decisions

Ours to make, not questions for anyone else.

1. **Evidence retention for matched content.** Pattern identifier only, or a bounded
   redacted excerpt? Proposal: excerpt, capped, redaction-on-by-default, feature
   switchable.
2. **Table-size source.** `reltuples` estimate versus exact counts. Proposal:
   estimates, with staleness surfaced on the finding — exact counting on a large
   table is an expensive scan we should never trigger.
3. **Thresholds versus learned baselines for the first release.** Proposal: absolute
   proportion thresholds plus the five discriminators, and defer learned baselines
   until the corpus shows what they would add. **Now evidence-backed rather than a
   hunch** — published fleet measurements put strictly periodic databases at 0.2%
   to 3%, so a time-of-day baseline would learn a shape the median database does
   not have. See [`design/features.md`](design/features.md) §6.9.
   **Updated 2026-11-23: a per-relation learned profile now exists; time-of-day
   baselines stay deferred.** The benign week on dev's `catalog` gave the
   evidence the corpus could not: 97 HIGH false positives in 37 days, all from
   small queue and lease tables that empty in every window. The agent learns which
   relations routinely empty for a learning period (default 14 days), then judges
   with that. The absolute threshold stays the floor during learning and for
   every relation the profile does not cover. See
   [`design/rules.md`](design/rules.md) §6.7.2.
4. **Where the discriminators run.** Proposal: inside the rule stage as first-class
   features, so their outcome is visible in `benign_patterns_checked` rather than
   silently suppressing a finding.
5. **Whether key density should be withheld for prefix extent's reason.** They are
   currently one measurement with one availability flag, so a relation whose key
   range was never observed reports neither. Density needs no such observation — it
   is deleted rows over the span of deleted keys, complete from the deletions
   alone — so tying it to extent withholds a number that could be produced, and
   §6.4 records exactly the figure that was lost to it. Splitting them would give
   the two features different denominators and could make the window's extent and
   density describe two different relations, which is the defect that once made
   `proportion` describe the wrong table. Not decided here because #54 was about a
   per-relation answer to a per-relation question, and this is a different question
   with its own risk. Revisit when a consumer wants density that extent cannot
   accompany.

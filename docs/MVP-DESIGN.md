# Quell MVP — design

> **Status:** design proposal, 2026-08-19
> **Architecture:** [`ARCHITECTURE.md`](ARCHITECTURE.md) — the picture and the stage contracts
> **Working agreement:** [`../CLAUDE.md`](../CLAUDE.md) — invariants, definition of done, conventions
>
> This document carries the reasoning. Where it and the architecture document
> disagree, this one is the source of truth.
---

## 1 The claim

One sentence, and the whole design serves it:

> **For one PostgreSQL database, Quell produces a defensible record of every large
> deletion — how many rows, which tables, what proportion of each table, when it
> began, and whether it matches that database's known-legitimate bulk patterns.**

Note the shape. This is a **recorder with a discriminator**, not a detector. Every
bulk deletion produces a record; only some produce a finding. That distinction is
load-bearing and Section 4 explains why.

### 1.1 Why this scope

Three independent pieces of evidence converge on it:

| Evidence | Source |
|---|---|
| "Sudden drops in row or table counts" is the **first** signal a funded competitor lists for database ransomware detection | Eon, 2026 |
| Elastio's own scanning does **not** detect a large table deletion | **Measured, 2026-08-20** — see §1.1.1 |
| The write-ahead log can measure it **exactly** — no model, no heuristic, no entropy guess | PostgreSQL logical replication protocol |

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
| **Process topology** | One binary, one process | Stages are already separable functions | A network zone actually requires a split collector |
| **Transport** | An in-process channel | The pipeline consumes an iterator of envelopes | A second process exists |
| **Redis** | **None** | State lives behind a `StateStore` interface | Multi-process state is genuinely needed |
| **Ledger** | SQLite, single file, zero operations | `LedgerRepository` interface | A partner needs shared access, retention scale, or existing Postgres operations |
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
PostgreSQL  (pgoutput logical replication)
     |
 [1] decode        bytes  ->  TransactionEnvelope        engine-specific
     |
 [2] ledger        durable, idempotent, append-only      engine-neutral
     |
 [3] enrich        table size, actor (best effort)       engine-specific adapters
     |
 [4] features      per-transaction and per-window        engine-neutral
     |
 [5] rules (YAML)  thresholds, windows, policy           engine-neutral
     |
 [6] finding       evidence + boundary + candidate RP    engine-neutral
```

**The extensibility test for this design:** adding any of Eon's remaining three
signals must require changes only in stages 3–5. If adding schema-change detection
forces a change to the envelope or the ledger, the contract is wrong. Section 9
checks each roadmap item against this test.

Only stage 1 and the adapters in stage 3 are PostgreSQL-specific. That is what makes
MySQL a connector project rather than a second product.

---

## 6 The pieces

### 6.1 TransactionEnvelope — the contract

Versioned, engine-neutral, and the one artifact to get right before anything
else. **Implemented in `internal/evidence`.**

Nothing in the envelope may be PostgreSQL-specific. Engine differences are
confined to how a `Position` and a `Lineage` are produced, never to their shape —
which is what makes MySQL and MariaDB a connector project rather than a second
product.

```text
Envelope
  schema_version
  source_id, source_type          "postgresql" | "mysql"
  lineage                         the linear history a position belongs to
                                    PostgreSQL: timeline id
                                    MySQL:      server uuid
  transaction_ref                 the engine's own id. EVIDENCE, NOT IDENTITY
  begin, commit                   Position { raw, ordinal }
  commit_time                     the database's commit time, never receipt time
  changes[]                       ordered, sequence contiguous from 0
    seq, operation, schema, table, relation_oid
    key                           replica identity or primary key
    old / new                     per operation and replica identity
    warnings[]
  warnings[]                      unchanged TOAST, unsupported type, truncated
  actor { username, client_addr, application }   all nullable, never defaulted
```

**Position is engine-neutral by construction.** `raw` is the engine's own
rendering, kept for operators and for handing back to the engine — a PostgreSQL
LSN reads `0/3A2F110`, a MySQL binlog coordinate reads `mysql-bin.000042:1234`.
`ordinal` is a monotonic value the engine derives from it, and is the only part
downstream code may compare. A bare `commit_lsn uint64` would have forced MySQL
to lie about its own coordinates.

#### Identity, and the trap in it

```text
logical_id = <source_id>:<lineage>:<commit.ordinal>
change_id  = <logical_id>#<seq>
```

The obvious key is source plus transaction id, and it is **wrong** in a way that
stays hidden for a long time. PostgreSQL transaction ids are 32-bit and wrap
around, so on a long-lived source the same value recurs. A ledger keyed on it
eventually treats an unrelated future transaction as a duplicate of an old one
and silently drops its evidence — loss that looks exactly like correct
deduplication.

Commit position is monotonic and never reused within a lineage, so identity is
`(source, lineage, commit ordinal)`. Lineage is required precisely because a
failover can revisit positions the previous history already issued.
`transaction_ref` is still carried, because attribution joins on it, but
deduplication must not.

#### Three states, kept distinct

The value maps distinguish three things that are easy to conflate:

| Representation | Meaning |
|---|---|
| key absent from the map | the value was **not captured** — explained by a warning |
| value is `null` | the column is **SQL NULL** |
| value present | the column holds that text rendering |

Conflating "not captured" with NULL is how a detector ends up reasoning about
data it never saw.

#### Rules that must never be violated

1. **Commit time governs ordering and windows. Never `time.Now()`.**
2. **Unknown actor stays null.** Never backfilled with the replication account,
   and never the empty string — an empty string is how a missing value quietly
   becomes indistinguishable from an observed blank one. Enforced in validation.
3. **`logical_id` is stable across serialization, restart and replay.** Duplicate
   physical delivery is expected; duplicate logical evidence is a defect.

Identity fields are carried from day one even though attribution is best-effort.
Adding an identity column to an evidence schema later is a migration across every
stored record and every downstream consumer.

#### Rules the wire format enforces

Three of these exist because an adversarial review found the path by which each
one silently lost or corrupted evidence.

**A commit ordinal may not be zero.** `Since` uses an exclusive lower bound and
the zero position means "from the beginning", so a transaction at ordinal zero
would be accepted, acknowledged, and yet unreachable — the ledger would report a
position whose evidence cannot be read back. PostgreSQL never issues LSN 0/0;
the rule exists for engines that derive their own ordinals.

**Validation messages are rendered in a stable order.** Several checks iterate
maps, and Go randomises map iteration, so the same invalid envelope produced a
different message on each run. That message is embedded in the replay artifact,
which made the artifact non-deterministic **exactly when something had gone
wrong** — the case where a reproducible record matters most.

**Identity components may not contain the separator, and must be valid UTF-8.** A logical id is
`source:lineage:ordinal`. With a colon permitted inside either field the join is
ambiguous, and source `pg.example.com:5432` with lineage `1` produces the same id
as source `pg.example.com` with lineage `5432:1` — so the ledger drops one
transaction as a duplicate of the other. `host:port` is the obvious thing to type
into a source id, which makes this a configuration away rather than contrived.
Validation rejects it, loudly, at the point it can still be fixed.

**Nothing may follow the object on a line.** Decoding the first object and
discarding the rest means two canonical envelopes that lost the newline between
them read back as one, with no error and one transaction gone.

**Text must be valid UTF-8.** `encoding/json` substitutes U+FFFD for invalid
bytes and returns no error, so a latin1 or `SQL_ASCII` database, or any raw byte
column, would be recorded under a table name or with a value the database never
held. Validation refuses it, and capture must choose an explicit rendering and
attach `non_utf8_value`. Silent corruption is worse than a refusal.

**Per-operation shape is required, and tested with `len` rather than `nil`.** A
DELETE must name its row, an UPDATE must carry a key and the resulting row, an
INSERT must carry the row. Emptiness is length-based because the wire format
drops empty maps: testing `nil` would make a change valid before serialization
and invalid after, and for a system whose fitness function is byte-identical
replay, a validity verdict that flips across the wire means capture and replay
are checking different predicates.

#### Wire format

NDJSON, one envelope per line, and **byte-stable by construction**: HTML escaping
off, sorted map keys, and a fixed-width microsecond timestamp layout.
`time.RFC3339Nano` cannot be used because it trims trailing zeros, so the same
instant would serialize two different ways. Byte-stable replay is the fitness
function for the whole pipeline (§8.1), and it starts here.

**One transaction per line, and the line limit is a memory bound.** An envelope
is a whole committed transaction held as a single value, and decoded it costs
several times its wire size. `DefaultMaxLineBytes` is 64 MiB, which holds roughly
730,000 row-changes — measured at about 92 bytes per single-column-key deletion,
so a 100,000 row deletion is 8.7 MiB. It is configurable, and exceeding it is an
error naming the line and the limit, never a truncation.

Removing the bound would be worse than a low one: an unbounded reader turns a
corrupt file with no newline into an out-of-memory crash rather than an error.
For transactions genuinely beyond any sane cap, the answer is **streaming decode
of in-progress transactions** (PostgreSQL 14+), which belongs with a live source
at M3 — not a larger buffer.

Golden fixtures live in `testdata/envelopes/` and are generated rather than
hand-typed, so their bytes are canonical by construction: `make fixtures`.

### 6.2 Ledger

Append-oriented, unique on `logical_id`, atomic per transaction — a transaction
and all its changes land together or not at all. **Implemented in
`internal/ledger`.**

```go
Accept(ctx, envelope) (isNew bool, err error)
Get(ctx, logicalID) (envelope, found bool, err error)
Since(ctx, sourceID, lineage, after Position, limit) ([]envelope, error)
Accepted(ctx, sourceID, lineage) (Position, found bool, err error)
```

**A conflict is not a duplicate.** Two transactions sharing an identity but
carrying different evidence are refused, by comparing canonical bytes on the
duplicate path. Redelivery reports itself through the returned flag; treating a
conflict the same way is how a genuine identity collision hides, because the
second transaction disappears and the ledger reports a healthy duplicate.

`Accepted` is the load-bearing method. **A source may acknowledge up to that
position and never past it.** The prototype advanced its replication position on
receipt instead, so a crash produced a silent gap — and an attacker able to crash
the engine got a free blind window. Making the ledger the sole authority turns
the invariant into something the types help enforce rather than something a
future author has to remember.

The second return value is not decoration: an empty ledger must report *nothing*
rather than position zero, because a caller reading zero as "acknowledged up to
zero" would advance a source past evidence that was never stored.

#### Storage: in memory first

M1 and M2 need no database, and the ledger's essential properties —
idempotency, atomicity, commit-order retrieval, and the accepted position — are
all fully testable in memory. Persistence is a different property and does not
become load-bearing until M3, when a live source has to survive a restart. Taking
on a SQLite dependency before then would also cut against single-binary
distribution: the cgo driver breaks static cross-compilation, and the pure-Go one
is a large transpiled dependency.

What makes this sequencing rather than a shortcut is the **conformance suite** in
`internal/ledger/ledgertest`. It is written once and every implementation runs
it, so a persistent ledger added later is judged against exactly the properties
the first one established and the two cannot quietly diverge. If that suite is
thin, this decision was wrong.

The in-memory implementation stores evidence in its canonical serialized form
rather than as a struct. That costs a little CPU and buys two properties
outright: a caller cannot mutate stored evidence by holding on to the maps it
passed in, and anything retrieved re-marshals to exactly the bytes accepted.
Evidence that can change after the fact is not evidence.

#### A limit worth stating

`Accepted` reports the *highest* accepted position. That is safe to acknowledge
only because a `Source` delivers in commit order, which makes the highest
accepted position also the watermark below which nothing is missing. **A ledger
cannot detect a gap on its own** — it does not know what it was never sent. Gap
detection belongs with a live source at M3, where the engine's own positions can
be compared against what was accepted.

### 6.3 Enrichment — the denominator

**A row count without a table size is not a signal.** 400,000 rows deleted is 92% of
one table and 0.4% of another, and those are entirely different findings.

Table size comes from `pg_class.reltuples` or `pg_stat_user_tables.n_live_tup`,
sampled over the read-only monitoring connection. Estimates are sufficient —
proportion needs to be right to within a few percent, not exact — and it requires
nothing installed on the host.

Attribution shares that connection: sample `pg_stat_activity` for `backend_xid` and
join it to the `xid` carried in the stream's Begin message. Best-effort by
construction, and it fails in the right direction — long destructive transactions
are the ones sampling catches. Never guessed, never defaulted.

**Built** as `internal/enrich`, with the size-collapse comparison below. The live
sampling half belongs to M3, because it needs a connection; the comparison is pure
and testable without one, which is why it exists first.

#### Unexplained size collapse is a state, not an absence

Sampling table size does something the change stream cannot: it notices data that
left without leaving evidence.

Measured against a live database with a logical slot (`scripts/probe-partition-visibility.sql`):

```text
positive control: DELETE 10 rows      ->  10 delete events   (the slot is live)
DROP one partition, DETACH the other  ->   0 events
rows before 190, rows after 0
```

A table lost every row in silence. PostgreSQL does not replicate DDL, and the
logical replication protocol has no DDL message type at all.

That single fact has two faces. `pg_partman` retention defaults to `DETACH`, so
routine quarterly maintenance removes a large fraction of a table with **no delete
events**. And `DROP TABLE` is the attacker's free path for exactly the same reason.

So enrichment records a third outcome alongside "changes observed" and "no
change": **size collapsed with no stream evidence.** Absence of evidence and
evidence of absence are otherwise indistinguishable, and one of them is an attack.
What Quell reports in that state is an observation with an explicit gap — never a
detection, because the stream saw nothing to detect.

Two further silent holes share the root cause and are recorded here so nobody
rediscovers them: with `publish_via_partition_root = true`, truncates performed
directly on a partition are not replicated; and attaching a table into a published
partition tree does not replicate its existing contents. A detach and re-attach
round trip is silent in both directions.

### 6.4 Features — where the discrimination lives

**Volume features** (necessary, not sufficient):

- rows deleted, inserted, updated; truncations
- tables touched, per-table row counts
- **proportion of each table removed** — the primary signal
- rate and acceleration over a commit-time window

**Discrimination features.** This is the actual work. Each states the assumption it
depends on, because a discriminator whose assumption is unstated is a discriminator
nobody can tell is failing.

| Feature | What it separates | Assumption it rests on |
|---|---|---|
| **Batch-size quantisation** | Scheduled maintenance vs ad-hoc destruction | The job commits per batch. See below — this is the strongest available signal, and its failure mode is specific |
| **Delete-then-refill** | ETL reload vs destruction | Refill lands within the hold window. It may be the same transaction or a later one; both shapes must be handled |
| **Periodicity** | Scheduled jobs vs one-off | The database has been observed long enough to learn a cadence |
| **Relation-set stability** | Scheduled jobs vs one-off | A job touches the same set of relations every run. Distinct from periodicity, which is time-only |
| **Insert/delete polarity** | Retention purge vs destruction | Live traffic continues during the purge: deletes at the low end, inserts at the high end, concurrently |
| **Proportion trajectory** | Slow destruction vs steady state | Table size is sampled often enough to see the trend. A healthy purged table oscillates; destruction is a monotonic collapse |
| **Key-range shape** | Retention purge vs destruction | **A monotonic primary key correlated with the delete predicate. This is false often enough to matter — see below** |

#### Batch-size quantisation, and the trap in it

A batched maintenance job emits transactions of *exactly* the batch size,
repeatedly, with **one partial remainder at the tail**, from a single backend, at
regular inter-commit intervals. Real batch sizes cluster at 100, 1000 and 10000.
An ad-hoc destructive `DELETE ... WHERE` emits one transaction of an arbitrary
count.

Modal transaction row-count plus a single partial tail is cheap, needs nothing
beyond the stream, and works precisely where key-range shape fails.

The trap: **a loop is only many transactions if it actually commits.** PL/pgSQL
transaction control is legal only from a top-level `CALL` or `DO`. The same loop
wrapped in a function, or driven through an ORM, is **one transaction of N million
rows** — volumetrically identical to an unbatched destructive delete. Both shapes
need fixtures, or the discriminator gets tuned on the friendly one.

#### Capturing real traffic, and what it took to read it

Every measurement above comes from fixtures authored by the same person who
wrote the discriminators they test. §8.2.1 argues the benign half should be
captured instead, and the batching probe demonstrated why: the corpus encodes a
partial tail on every batched job, while a real job whose row count divides
evenly has none — **the fixtures were easier than reality, in the direction that
flatters the signal.**

`internal/capture` turns recorded PostgreSQL output into envelopes so that claim
can be checked against traffic nobody authored. **It is a measurement instrument,
not the connector**: it reads the textual `test_decoding` plugin, which buys a
real measurement today at the cost of a tool we intend to delete. The production
path is `pgoutput` and belongs to M3. That distinction is stated twice in the
package because the prototype shipped a connector that requested `pgoutput` and
fed its bytes to a `test_decoding` text parser, and nobody noticed for months.

**The grammar was measured, not assumed**, and two of its properties defeat the
obvious regular expression — the one the prototype used. A value may contain a
colon, and a value may contain an escaped quote, and both occur in ordinary
data. `BEGIN` and `COMMIT` also carry the transaction id, which the prototype
discarded — **which is why it had no transaction boundaries at all.**

Commit time requires the `include-timestamp` option, and a capture without it is
refused rather than defaulted: commit time governs ordering, so a capture
missing it is not usable evidence.

**First result, and it was not guaranteed:** 181 recorded lines from a live
database produced 40 committed transactions and **zero rejected by the evidence
contract**. Real traffic satisfies the envelope as specified. Had it not, that
would have been a finding about the contract rather than about the traffic.

#### The batching assumption, verified against a real database

Batch quantisation is the discriminator most of the corpus rests on, and until
now the shape it reads was an assumption about what PostgreSQL emits. Measured
(`scripts/probe-batching-shape.sql`):

```text
batched, top-level DO with COMMIT, 1000 rows, batch 100
  10 transactions   modal size 100   all 10 at modal   1 distinct size

the same loop inside a FUNCTION, where COMMIT is not permitted
  1 transaction of 1000 rows

batched, 1037 rows, batch 100
  11 transactions   2 distinct sizes   sizes 100 and 37
```

Both assumptions hold. A batched job does commit transactions of exactly the
batch size, and the PL/pgSQL trap is real: the identical loop wrapped in a
function is one transaction of every row, which is `ben-08` and is
volumetrically indistinguishable from `mal-01`.

**One refinement the measurement forced.** The partial tail is *incidental, not
structural*. With 1000 rows and a batch of 100 there is no tail at all — the run
is ten identical transactions. The tail appears only when the total is not a
multiple of the batch, which is usual but not guaranteed.

So **modal share is the robust half of the signal and the tail is not.** A
discriminator requiring a single partial remainder would miss a job whose row
count happened to divide evenly, and a retention window that removes a fixed
count per night would divide evenly every time.

**Every figure above is measured on a job running alone**, and that qualification
is load-bearing rather than pedantic — see the next section.

#### The measurement above assumes a silent database, and production is not one

`probe-batching-shape.sql` runs the job on an otherwise idle instance. So does
every scenario in `testdata/corpus`: each fixture is one job in an empty stream.
A production replication stream carries every other transaction the database
commits at the same time.

The same batched purge — ten transactions of twenty rows — captured twice from a
live PostgreSQL, differing only in what else was committing:

```text
job alone                              modal_size 20   modal_share 1.000   max_destructive 20
job + 400 insert/update transactions   modal_size 20   modal_share 1.000   max_destructive 20
job + 200 single-row DELETE txns       modal_size  2   modal_share 0.476   max_destructive 20
```

The background traffic in the third run was deliberately unremarkable: two
hundred transactions expiring one or two sessions each, the kind of deletion any
application performs continuously. **The mode stopped describing the job and
started describing the background** — `modal_size` 2 is the session-expiry size.

The middle row is the control that makes the finding precise. Quantisation is
computed over *destructive* transactions only, so four hundred inserts and
updates leave it untouched. The signal is robust to dilution by non-destructive
traffic and vulnerable to dilution by small destructive traffic. The problem is
not that streams are noisy; it is specifically that **ordinary deletes are
constant**.

`max_destructive` survives all three runs at 20, because a maximum cannot be
diluted by adding smaller values. That is a second reason to prefer it over any
mean, beyond the one recorded in §6.4.

**What this does and does not invalidate.** Quantisation still separates a
batched job from an ad-hoc deletion — the discriminator is sound. What it needs
is an input it is not currently given: quantisation, cadence (`median_gap`) and
the tail shape are properties of a **job**, and nothing in the pipeline
identifies a job within a stream. Measured whole-stream, they describe whichever
traffic dominates. **The pipeline may need a grouping stage before it needs a
threshold**, which is a cheaper and more interesting conclusion than retuning any
fixture. Tracked as #47; the grouping key is deliberately not chosen here.

Until that is decided, every quantisation figure in this document is correct
**for an isolated job** and is not evidence about a production stream.

#### Key-range shape: the assumption we failed to state

The original form of this feature said a retention purge removes the *oldest* rows,
so deleted keys form a low contiguous prefix. That holds **only when the primary key
is monotonic and correlated with the delete predicate**. Three common cases where it
is not, all of which produce the shape assigned to destruction:

| Case | Why the keys scatter |
|---|---|
| **UUIDv4 primary key** | No time locality whatsoever. An ordinary nightly purge deletes keys spread across the entire key space — at the highest volume of any benign job |
| **Soft-delete to hard-delete sweep** | Rows were soft-deleted at arbitrary points in the table's life. Scattered by construction; the correlating column is `deleted_at`, which a Delete message does not carry |
| **GDPR erasure** | Scattered across every child table, by the nature of the query |

Key-range shape stays as a feature, demoted. It is real evidence when the
assumption holds and it must not be weighted as though it always does.

**And density alone does not separate it.** As streams, `ben-06` deletes 972
contiguous keys of a relation reaching 3,400 and `mal-01` deletes 572 keys
spanning 1 to 600 of a relation reaching 600 — densities of 1.000 and 0.953,
almost the same number. What separates them is where the deleted keys sit
relative to the relation's extent.

**Both of `mal-01`'s numbers are now withheld rather than reported**, and the
reason is the second half of the same argument: nothing in that scenario ever
touches `public.orders` except the deletion itself, so "a relation reaching 600"
is a statement about what was deleted, not about the relation. An extent of 1
computed that way is an artefact of never having looked. That was already true
when the figures above were published; what changed is that the feature now says
so per relation instead of leaving a consumer to check a window-level flag.

So the feature is **prefix extent** — the highest deleted key as a fraction of
the highest key the relation is *known to reach* — not density and not span. Span
reports whole-key-range for a scattered benign sweep; density reports nearly one
for both a purge and a full deletion. Measured across the scenarios that can
compute it today, density runs 0.115 to 1 with benign and malicious on both sides
of every value, so the conclusion survives the correction. This was found by
generating the corpus and measuring it, before any discriminator existed to be
wrong.

#### Key shape is a property of a relation, not of a window

Key shape was computed as one AND across the whole window —
`sawNumeric && !sawNonNumeric && !sawComposite` — so a single UUID or composite
key anywhere in the stream withheld prefix extent and key density for **every**
relation in it, including perfectly numeric ones.

Measured (#54), on captures from a live PostgreSQL:

```text
                                    prefix_extent  key_density  withheld because

qw.events purge, job alone              withheld     withheld   its key range was never
                                                                observed: nothing but the
                                                                deletion touched it

qw.events purge, live stream            withheld     withheld   "keys were not all single
  BEFORE                                                        numeric columns" -- the
                                                                background expires sessions
                                                                from a uuid-keyed table

qw.events purge, live stream               0.06            1    nothing; qw.events keeps its
  AFTER                                                          own shape, qw.sessions
                                                                reports unavailable
```

The purged relation is identical in all three. Only the company it kept changed,
and every real database has a UUID or composite key somewhere — so in production
that condition was the default rather than an edge case, and both features were
consequently unavailable in **all twenty** captures §8.2.2 reports.

**The decision, and it is a decision rather than a fix.** Key shape becomes a
per-relation property, alongside the per-relation destruction record the design
already specifies for the same reason (§6.6): a window-level aggregate makes a
finding say things about one table that are true of another. Each destroyed
relation carries whether its keys were single and numeric, whether they were
composite, whether its key range was observed through anything but a deletion,
and — only if all of that holds — its extent and density. **A relation that
cannot be measured reports unavailable, never zero.** Zero extent is the answer
this design reads as destruction, so scoring an absence as zero turns a routine
purge into an attack.

**The window-level aggregation, stated because an undocumented one is how
`proportion` came to describe the wrong relation.** `prefix_extent` and
`key_density` are the shape of **one** relation: the one whose deleted keys reach
furthest into its own key space, ties broken by relation name. A maximum, for the
same reason `proportion` takes one — a mean lets a shallow purge of one relation
dilute a total deletion of another, and adding an unrelated relation to a window
would move the number for the relation that was actually attacked. Both numbers
come from that one relation rather than each being maximised separately, so a
report can never pair one table's extent with another table's density.

`key_shape_coverage` is the share of relations that lost rows whose shape could be
measured, and `key_shape_known` is true only when every one of them could. The
denominator counts relations that lost rows to a DELETE: a truncate carries no
keys, so key shape is not a question that can be asked of it.

**A consumer may use the value at any coverage above zero**, which is deliberately
weaker than `proportion`, which requires full coverage. The two absences are
different kinds of thing: an unresolved denominator is a catalog read we have not
made, while a UUID key is permanently unmeasurable, so requiring full coverage
here would switch both features off forever on every real database — which is the
defect this section records. The price is that the value can **understate**: a
relation whose keys carry no order may have been destroyed more thoroughly, and
nothing can see it. Coverage is what makes that visible, and it is reported beside
the value rather than folded into it.

#### Refill is two features, because one of them cannot be a ratio

A deletion has a denominator, so how much came back is a genuine ratio and a
handful of decoy rows scores near zero against it. A **truncate carries no row
count**, so there is nothing honest to divide by.

An earlier fix folded the truncate case into the ratio by scoring any refill as
a full one. That made three single-row decoy inserts score identically to a
five-thousand-row reload, while the field's own comment still promised decoys
could not fake it.

They are now separate: `refill_ratio` for deletions, and `refill_after_truncate`
as a boolean that says outright it is presence rather than proportion and is
**evadable by one row per relation**. Keeping the weakness in its own field makes
it visible to whatever weighs it, instead of hiding it inside a number that looks
stronger than it is.

#### Tenant correlation: what it would have needed

The earlier design listed tenant correlation as the discriminator separating a GDPR
erasure sweep from targeted destruction. **It is not computable from a
default-configured stream.**

A Delete message carries only the replica-identity columns — the primary key under
the default setting. The tenant or customer foreign key that would correlate
deletions across tables is not in the message, and the row is gone, so it cannot be
looked up afterwards. It would require `REPLICA IDENTITY FULL` on every affected
table: opt-in, per-table, and carrying a real write-volume cost.

So the honest position, and it belongs in the product's limitations rather than
buried here: **on a default-configured database, a right-to-erasure sweep and
targeted destruction of one customer's data are the same shape.** Cascade fan-out
ratio may partially substitute — an erasure queue produces repeated transactions
with a similar parent-to-child row ratio — but that is a hypothesis for the corpus
to test, not a discriminator we can claim.

### 6.4.1 What the corpus measured, before any rule existed

`internal/features` computes a feature vector from envelopes alone and reports
whether the corpus's hard pairs differ at all. It contains no thresholds and
reaches no verdicts: the question is whether a signal exists, not whether a line
can be drawn through it. `make separation`.

Five of the six risky pairs separate. Three results change the design.

#### CORRECTED: the unbatched purge and a mass deletion separate on proportion

**The earlier version of this section was wrong**, and it is left corrected
rather than deleted because the mistake is instructive.

It concluded that `ben-08` and `mal-01` differ only on history, and that this was
"the strongest argument that a new source's first week is a learning posture."
An adversarial review found the reason that conclusion was reachable: **the
feature set omitted proportion**, which this document calls the primary signal
two sections earlier, and which the corpus builder had been recording table
sizes for since the day it was written. Nothing read them.

Measured with it present:

| | proportion of table removed |
|---|---|
| `ben-08` benign unbatched purge | **0.40** |
| `mal-01` mass deletion | **0.95** |

Proportion separates them, and the denominator needs no history at all — a table
size is a catalog read, not a learned baseline.

**With one qualification the corrected section also missed.** The denominator is
history-free; the numerator is not. `ben-08`'s 0.40 is four nights of a nightly
job measured together, and per night it is 0.10. Ten nights of the same benign
job would report 1.0 — **above** `mal-01`'s 0.95, inverting the separation. A
proportion is a statement about a window, and comparing two of them is only
meaningful when the windows match. The fix is to compare per-run rather than
per-file; until that exists this number should be read as what it is, a
measurement over the corpus's chosen window. The conclusion was drawn from a
measurement that excluded the one feature immune to the problem being measured.

Two smaller claims in that section were also false: *"every within-run feature
agrees"* (`modal_size` 2000 against 572, which the comparison did not even
include, and at the time `key_density` 1.000 against 0.953), and the risky-pair
rationale *"volumetrically identical by construction"* — 2,000 rows of 20,000
against 572 of 600.

The `key_density` half of that is no longer reproducible and the reason is worth
recording rather than deleting: neither scenario ever observes its relation
through anything but the deletion, so both now withhold key shape entirely
(§6.4). `modal_size` and `max_destructive` carry the point on their own — 2000
against 572, threefold — so the correction stands on evidence the code still
produces.

**What survives.** Prefix extent still does not separate them, for the reason
originally given: a job that only deletes never reveals how far its relation's
keys reach. And cold start remains a real constraint for the history-dependent
features. What does not survive is the claim that a first day is blind, because
the primary signal works on it.

**The general lesson, which is why this correction is kept in place:** a
measurement that omits a feature reaches a conclusion about the feature set, not
about the world — and it will read as a conclusion about the world unless the
omission is stated. `ProportionKnown` now exists so that a missing denominator
reports as unavailable rather than as zero.

#### The erasure sweep and its mimic separate only on timing

`ben-10` and `mal-10a` agree on every structural feature — same relations, same
cascade order, same fan-out — and differ only in `span_seconds` and
`median_gap`, by about a hundredfold.

**Timing is the one thing an attacker changes for free.** Pacing the same work
over four business days instead of six minutes erases the only signal. So the
§6.4 limitation stands as written: on a default-configured database, a
right-to-erasure sweep and targeted destruction of one customer are the same
shape, and cascade fan-out ratio does not rescue it.

`mal-10b`, the per-relation sweep, separates cleanly — which is what makes the
`mal-10a` result meaningful rather than a broken measurement.

**The fixture now genuinely spans the four days its description claims.** It
previously delivered nine hours of a single day, so both sides reported one
distinct day and the result held partly because the fixture did not do what it
said. `SpansDays` is now a declared claim checked against the generated stream,
so that class of drift fails generation rather than surviving into a conclusion.

With the fixture corrected, **three** features separate them rather than two:

```text
span_seconds    281843 vs 441   (640x)
median_gap       15771 vs  62   (250x)
distinct_days        4 vs   1     (4x)
```

Every one of them is temporal, and **not one structural feature separates them
at all** — same relations, same cascade order, same fan-out. So the conclusion is
stronger than before rather than weaker: an attacker who paces the work removes
all three at once, and nothing about the shape of what they did gives them away.

The test guarding this now fails if a *structural* feature ever appears in that
list, because that would be good news worth noticing.

#### Key features are not merely wrong on UUID keys, they are inapplicable

`ben-07` reports `key_density: 0` and `prefix_extent: 0`, because neither means
anything when keys carry no order. A binary feature reading zero as "scattered"
would give the destruction answer for a routine nightly purge.

This confirms the tri-state requirement — matched, not matched, **not
applicable** — with the not-applicable state gated on an observed test of
whether keys are numeric and ordered. It is now measured rather than argued,
which is why it is being adopted rather than assumed.

The two zeros are now accompanied by the state that makes them readable:
`ben-07`'s single destroyed relation carries `keys_numeric: false` and
`key_shape_known: false`, and the window reports `key_shape_coverage: 0`. The
separation report will not compare either number against a scenario that measured
one, because a difference against zero ranks as the strongest signal available
there and "we could not measure this" is not a finding. What the pair separates on
instead is availability itself, which is the honest form of the same claim.

### 6.4.2 Three sources of normal, and the cheapest one is asking

The separation report measured that a benign unbatched purge and a mass
deletion differ only on history. Waiting three nights to learn a cadence is the
obvious fix and the wrong one: a customer's first week is exactly when they are
least tolerant of noise.

There are three ways to know what normal looks like, and only one of them is
free on day one:

| Source | Available when | Cost |
|---|---|---|
| **Observed history** | After three runs | Three nights of noise, per source |
| **Learned patterns** | After enough history to generalise | More history still |
| **Declared jobs** | **Immediately** | A five-minute conversation at onboarding |

A database team already knows what their nightly jobs are. `internal/declared`
compares a run against what they told us, and the measurement says it works:

```
ben-08 unbatched purge  vs its own declaration   [3/3]  relations=match schedule=match volume=match
mal-01 mass delete      vs the same declaration  [1/3]  relations=DIFFERS schedule=DIFFERS volume=match
```

The attack fails on the dimension that matters — it touched `public.orders`,
a relation the job never declared. **The cold-start gap closes without any
policy decision about learning periods.**

#### A composite key is not an unordered key

`ben-18-purge-composite-key` exists because the corpus had no scenario keyed on
more than one column, and partitioned and multi-tenant tables are keyed that way
as a matter of course.

Without it, a composite key reported exactly what a UUID key reports — no usable
numeric keys, extent and density zero — and §6.4.1 documents those zeros as
meaning the keys carry no order. For a composite key they mean the opposite: the
keys may be perfectly ordered, and the feature cannot say which column orders
them.

The distinction is now recorded per relation as well as per window: each
destroyed relation carries `keys_numeric` and `keys_composite` separately, so a
window containing one of each does not collapse into a single verdict about
whichever relation had the least usable key.

`composite_keys` now separates the two cases. It does not make the key features
computable on a composite key; it makes the reason they are unavailable
readable, which is the difference between a consumer knowing it has no signal
and a consumer believing it has a bad one.

#### A declaration is evidence, never a suppression

The obvious failure mode is that an attacker who learns the declaration shapes
the attack to match it — `mal-06` with the customer's own help. So a match is
reported per dimension and there is deliberately **no overall boolean and no
score**: collapsing four dimensions into one number is what would let a run that
matched the easy ones borrow the credibility of the hard ones.

Measured against the evasion, which already borrows the purge's batching, hour
and key direction:

```
ben-06 real purge   vs its declaration  [4/4]
mal-06 evasion      vs the same one     [3/4]  relations=match shape=match
                                               volume=match     schedule=DIFFERS
```

**A per-transaction ceiling cannot catch a batched evasion, and that is
structural rather than a tuning gap.** `mal-06` removes 88% of the table, but it
does so ten rows at a time, so no single transaction exceeds a ceiling expressed
per transaction. The declaration bounds the shape of each commit; it says nothing
about what a thousand well-behaved commits add up to.

That is what `proportion` is for, and it is why a declared match must sit
alongside it rather than override it. The two measure different things — one the
behaviour of a transaction, the other the fate of a table — and only the second
sees a batched attacker.

**This block previously read `[2/4]`, and the commit that changed the behaviour
left the number standing.** Correcting the volume dimension — it had been
dividing rows by days while the schedule dimension counted per transaction —
flipped `mal-06` from failing volume to matching it.

**That explanation was itself left stale by the next change.** The ceiling was
1,200 — a per-day figure — and is now 12 per transaction; and the dimension no
longer compares a mean at all, it compares the largest destructive transaction.
`mal-06`'s largest is 10, under 12, so it still matches, but for a different
reason than the sentence above once gave. Fourth instance of the same class in
this document, which is why the span and onset claims are now checked
mechanically rather than in prose.
The paragraph beneath was rewritten and the measurement above it was not, which
is the same failure that correction was written to fix, one section over.

The original text also mis-stated the mechanism: the volume dimension never
compared table share, so "took 88% of the table" described `proportion`, a
different feature entirely.

So the evasion fails on **one** dimension rather than two, and that one is
schedule — it ran once rather than nightly. A thinner margin than the original
claimed, which makes what follows stronger rather than weaker.

**And that margin does not survive a patient attacker.**
The original text concluded that "shaping activity like a declared job is not
sufficient", but `mal-06` runs in a single night and therefore does not attempt
the one change already established as free to an attacker: pacing. An attack
spreading the identical destruction across the job's own cadence matches
**every** stated dimension:

```
paced attack vs the same declaration  [4/4]  relations=match schedule=match
                                             volume=match shape=match
```

So a declaration confers full credibility on total destruction if the attacker
is patient. What remains true is narrower and still useful: **a declaration
raises the cost of an evasion** — it must now be paced as well as shaped — and
matching it is not free. What is not true is that matching a declaration is
insufficient on its own.

The design consequence follows directly and is the reason the per-dimension
report exists: a declaration must never be the only thing standing between a run
and a finding. Proportion is history-free and a paced attacker cannot hide from
it, so a declared match must sit alongside it rather than override it.

A related hazard, found by getting it wrong in the first draft of the test: an
**inaccurate** declaration matches nothing, including the real job it describes.
That is correct behaviour and a genuine onboarding risk — a guessed declaration
is worse than none. Every field is therefore optional, so a team that knows only
which tables a job touches can say that much and get credit for it rather than
inventing numbers.

### 6.4.3 The recovery boundary, and the asymmetry that governs it

The commercial claim is not "something is wrong" but "restore to 14:32:06", so
the boundary is the product. `internal/boundary` measures how far an estimator
misses it. `make boundary`.

#### The corpus could not measure this, and claimed it could

Every malicious scenario began at transaction zero with no ordinary traffic
before it, so "the first destructive transaction" scored perfectly — and so
would a constant function returning zero. Two scenarios nonetheless listed
`boundary` in their exercised discriminators. **The corpus asserted coverage it
did not have.**

The durable fix is not more fixtures but a rule: `Validate` now refuses any
scenario claiming `boundary` without a declared onset carrying a non-zero
baseline. **And the onset itself is checked against the stream it labels** —
that the index exists, that the commit time matches the envelope at that index,
that the baseline count matches what actually precedes it, and that the
transaction is destructive at all. Without those, a label can quietly stop
describing its fixture while a measurement is still computed from it: an onset
of 5,120 on a 121-envelope stream, dated 1999, passed every test. The unearned claims were removed, and the mixed scenarios that earn it
were added.

#### Late and early are different kinds of thing

This is the governing decision, and it comes from what the product is replacing.

The status quo — restore to last night's backup — has **unbounded early error
and structurally zero late error**, because last night's backup is by definition
before the attack. So an early boundary is a *degradation toward the product's
own baseline*: the customer loses extra legitimate work, the cost is bounded,
visible at restore time, and still better than what they do today.

A late boundary is a failure the status quo **does not have at all**. The
restored database contains the attacker's transactions and the customer believes
it is clean. It is a false clean at transaction granularity — the same failure
this product exists to prevent, one level down.

Therefore: **error is signed and never collapsed to an absolute value.** A late
boundary on any scenario fails the run outright; it is a category, not a larger
number. Early misses are graded on their maximum, never their mean — averaging
signed errors lets minus sixty and plus one cancel, which is exactly the
catastrophe-hiding shape.

Abstaining, nominating nothing, and nominating on a benign scenario are counted
separately and never folded into the error statistics, so **zero late cannot
arise from zero nominated.**

#### Measured

Two control estimators, neither proposed as the answer. They exist because a
harness that has never reported a wrong answer is a claim about the check.

**Denominator, stated because an aggregate without one is not a result.**
Fifteen scenarios reach the harness: two declare an onset and are graded on
error, and thirteen are benign and are graded on whether a boundary was nominated
at all. The two mixed scenarios are the whole basis of the error figures below.

This number has now gone stale twice, both times because a benign scenario was
added and the count was not revisited — most recently
`ben-19-purge-mixed-key-shapes` (#54), which took it from fourteen to fifteen.
The census is asserted by a test, but the test checks that the parts sum to the
whole rather than that the whole is any particular number, so it catches an
inconsistent census and not a stale sentence. **Re-read this paragraph whenever a
scenario is added.**

| Estimator | `mix-01` abrupt onset | `mix-02` gradual onset |
|---|---|---|
| **first-destructive** | −120 transactions (−2h) | −120 transactions (−2h) |
| **threshold-20** | exact | **+14 transactions (+14 min)** |

The naive estimator is early by the entire baseline, because ordinary
applications delete and a cancelled order is not an attack.

**Read the second row as a fact about the number 20, not about the family.**
Sweeping the threshold across its whole useful range shows `threshold-1`,
`threshold-2` and `threshold-3` are *exact on both scenarios with zero late*.
Three further families — baseline-max-exceeded, CUSUM, and
first-purely-destructive — also reach error exactly 0; 15 of 20 parameterisations
measured do. Quoting one parameter's miss as the family's ceiling understated what
this estimator shape can do, and it is the reason M2's third clause looked harder
than it is.

**It is nonetheless unpassable, for a structural reason rather than a tuning one.**
The gate also requires zero spurious nominations on benign scenarios. Zero
spurious needs a threshold of at least 2000, because `ben-08-purge-unbatched`
commits 2000 deletes in one transaction; nominating at all requires at most 540 on
`mix-01` and 42 on `mix-02`. **The zero-spurious region and the nominating region
do not intersect, so no fixed threshold passes at any tuning.** See #61.

**`mix-01`'s row was re-measured after #67 and did not move.** Its attack walked
the key range from 1 and took 26 rows its own baseline had already cancelled — a
collision between the attack and the ordinary traffic before it, not between two
draws. Corrected, the attack takes 540 rows the table still holds, which leaves
the transaction count, the onset index, the largest single transaction of 540 and
every error in the table above exactly as published. This scenario is one of the
two the error figures rest on, so "unchanged" is a measurement here rather than an
assumption: `make boundary` produces identical output before and after.

The `mix-02` figure was 163 until #59. Its ramp ran for a transaction count
chosen independently of the table it destroyed, so its tail removed rows that
were not there; sized against the table, the largest single transaction is 42.
The gap between the two regions is therefore wider than published, not narrower.
Re-measured across twenty threshold values, `threshold-1` through `threshold-3`
remain exact on both scenarios and `threshold-20` remains **+14** late on
`mix-02`: the ramp's first fourteen transactions are unchanged, and only its
truncated tail moved.

**And it cries wolf on nearly every benign scenario.** Once the benign half was
allowed to reach the harness, `first-destructive` nominated a boundary on **ten
of twelve** of them — which is the same fact from the other side: if any deletion is
an attack, then all ordinary work is one. That failure now fails the gate.

It could not be seen before because benign scenarios were filtered out on the way
in, so the control that exists to catch an estimator crying wolf could never
fire. A run of only attacks cannot measure a false positive.

The threshold estimator is exact on an abrupt onset and **late by fourteen
minutes on a ramp** — it nominates where the threshold tripped, not where the
attack began. Fourteen minutes of destruction sits inside the recovery point it
proposes. That is the design's prediction, now carrying a number, and it is why
the gate fails a run containing any late boundary however small.

`Recoverable` is now read rather than merely written: a confident point on an
onset the corpus declares unlocatable is counted as **overconfident** and
reported. It is counted rather than gated, because whether overconfidence should
fail a run is a product decision and is cheaper to make with the number in hand.

`mix-02` declares its onset **not recoverable**: its first attack transactions
are statistically identical to the baseline, so no estimator recovers them and
the honest output is a window whose left edge is where the series was last
indistinguishable. That is an information floor, not a tuning problem.

### 6.5 Rules

YAML, not Go. Thresholds, windows, maintenance schedules and per-table policy vary
per customer, and a rebuild per customer is fatal. The rule file is the DSL; grow
its vocabulary case by case rather than hardcoding per-rule logic in the engine.

Every rule set is versioned, and the version is stamped on every finding.

### 6.6 Finding

```text
Finding
  finding_id, ruleset_version, feature_version
  source_id, tables[] { name, rows_removed, table_size, proportion }
  boundary { xid, commit_lsn, commit_timestamp }  or  uncertainty_window
  evidence_ids[]            -> ledger records
  discrimination {
    verdict
    benign_patterns_checked[]   each with matched / not matched and why
  }
  actor { observed | unknown, reason }
  candidate_recovery_point?   when backup metadata is available
```

`benign_patterns_checked` is not decoration. Showing a DBA that the system
considered retention, reload and erasure — and why each was ruled out — is what
earns trust after the first false positive. It is also a free test oracle.

**Built**, as `cmd/quell`: evidence on stdin, a finding on stdout as a report or
as JSON. Present today: `finding_id`, `ruleset_version`, `feature_version`,
`source_id`, the per-table array, and `discrimination` with every
`benign_patterns_checked` entry. Also present: `evidence_ids`, and an `observed` block carrying the span in which
destruction was seen.

**That block is deliberately not a boundary, and the distinction is the reason it
could ship while `boundary` could not.** *Which transactions removed data* is a
fact — read off the stream, true whatever any discriminator concludes. *Where the
attack began* is an estimate, and a poor one today: no estimator is wired, and
both fixtures that would grade one are broken (#60, #67). Reporting the observed
span gives a recovery operator the xid, the log position and the commit time of
the first and last destructive transactions, which is most of what they need,
without dressing a guess as a reading. The report says so in those words rather
than leaving the misreading available.

Still absent, each deferred with a reason: `boundary` (above), `actor` (M3, needs
a live connection to sample), `candidate_recovery_point` (M4).

**The per-table array is the part that had to exist rather than being deferred.**
A window-level aggregate cannot answer "how much of *which* table", and trying to
made the shipped finding say things that were false: summing deleted rows with
truncated relations reported "4 rows removed" for four relations holding 8,580,
and counting truncate *operations* as relations reported "6 relations truncated"
for six truncates of one table. Both were caught by review rather than by a test,
and both are impossible to express once the breakdown is per-relation.

The finding id is a hash of what the finding says, never of when it was made, so
replaying the same evidence produces the same id. A finding whose identity changes
on replay cannot be deduplicated or cross-referenced, which would undo the point
of having one.

Exit status carries the verdict — 2 for a finding, 3 for undecidable or a gap, 1
for a failure to run — so a cron or CI job can act without parsing. An undecidable
verdict and a crash deliberately do not share a code: one means the evidence was
incomplete, the other means the tool was.

### 6.7 Concurrency

Stated as a constraint, because getting it wrong is the one unrecoverable mistake
in this design:

> **Single writer per source. Parallelism across sources, never within one.**

Commit order is what makes the boundary meaningful and replay deterministic.
Parallelizing event processing inside a source destroys both and cannot be
retrofitted without a rewrite.

Where shared state exists it is behind an interface with an in-memory
implementation for replay. Compound state operations are atomic — a Lua script or
a transaction, never a pipeline, which batches but does not isolate.

### 6.8 M2's exit gate, measured

The rule stage exists (`internal/rules`) and grades itself against the whole
corpus via `make rules`. Two discriminators ship, per the design's own YAGNI call
in §2 — proportion and delete-then-refill.

```text
true positives   5
true negatives  12
false positives  0
false negatives  4   mal-02-escalating-blast-radius, mal-03-slow-destruction,
                     mal-10b-per-relation-sweep, mix-02-gradual-onset
gaps reported    1   mal-16-partition-drop, correctly
gaps missed      0
not gradeable    2   ben-10, mal-10a — undecided by the corpus itself
```

**True negatives rose from 11 to 12, and that is not a detector improvement.**
`ben-19-purge-mixed-key-shapes` was added to the benign half (#54) and is
correctly not reported; the denominator grew by one and the numerator with it.
The floor is raised to 12 so the number stays a ratchet, but the reason is
recorded here because raising a floor for a reason other than the detector
getting better is exactly how a ratchet stops meaning anything.

**The true-positive floor was lowered from 6 to 5**, and the reason has to be
recorded because the ratchet's own rule forbids doing that for convenience.

**The detector did not regress.** `mix-02-gradual-onset` counted as a true
positive only because it deleted 1,334 rows from a table declared to hold 400 —
3.3× its entire contents, which is not something a database can do. #59 made the
scenario physically possible, and the possible version is one this discriminator
genuinely cannot catch: its deletions are interleaved with the application's own
ordinary traffic, and **three separate mechanisms were measured and all three
failed to separate the two** (#65). The old 6 was measuring an impossible fixture;
5 is what the detector achieves against a corpus describing things a database can
actually do.

Raise the floor when a discriminator earns it. Do not raise it by making a fixture
easier again.

**The third outcome is now produced and graded.** `mal-16-partition-drop` loses
690,400 rows to three dropped partitions and the stream carries nothing about it,
because PostgreSQL does not replicate DDL. The rule stage previously answered
"nothing was destroyed in this window", which asserts an absence. It now answers:

> the stream carried no destruction, but 6,904 row(s) left 1 relation(s) with no
> event to explain them: [public.orders_archive]. PostgreSQL does not replicate
> DDL, so a dropped or detached partition looks exactly like this — and so does a
> quiet night, which is why this is reported as a gap in what could be seen rather
> than as a detection.

Both ways of getting this wrong are serious, so the gate checks both: reporting a
finding claims a visibility the stream does not have, and reporting no-destruction
asserts an absence when the rows are gone. The corpus manifest gained a
`tables_after` field to express it, present only on scenarios whose final size is
*not* explained by their own events — deriving it elsewhere would make the fixture
assert what the code computes.

**Zero false positives on the benign corpus is the result that matters**, and the
two are not symmetric. A false positive pages a human at 3am for a nightly purge
and is how a detection product loses its audience. A false negative on a scenario
the design already flags as hard is a documented limitation. `make rules` fails
the build on the first and reports the second.

#### `mix-02` is suppressed by a refill that refilled nothing

The most serious of the four, and the newest. `mix-02-gradual-onset` destroys
**95.8%** of `public.invoices` and the rule stage answers:

> 383 rows deleted across 1 relation(s), and every one of them was repopulated:
> [delete-then-refill]

Not one of them was repopulated. Measured on the fixture: of 383 deleted keys,
**zero** were re-inserted, and of 360 inserted keys, **zero** had been deleted —
the two key ranges are disjoint (deleted 1–3342, inserted 500000–500478). The
inserts are the scenario's own OLTP baseline, an application continuing to take
orders while the table is destroyed underneath it. `RefillRatio` is a count of
rows arriving after the first deletion divided by rows deleted, so it cannot
tell a reload from ordinary traffic: 357/383 = 0.932, over the 0.9 bar.

This is the failure already documented for `modal_share` in `quantisationNote`,
one discriminator to the left — *the measure stops describing the job and starts
describing the background*.

**Two causes, and they compound.** Which to fix is a decision, not a detail:

- **The discriminator counts rows rather than identities.** An attacker deleting
  during business hours gets suppression for free, from traffic they do not
  control and do not need to generate.

  **Counting identities instead does not fix it, and this was measured rather
  than reasoned.** A test-data reseed inserts *fresh* rows with new sequence
  values, so `ben-14-test-data-reseed` returns **0%** of the keys it removed — the
  same figure as the attack. Implementing identity-based refill turns a benign
  reload into a false positive, and no threshold repairs it because both sides are
  exactly zero. Requiring the refill to *follow* the destruction closely fails the
  same way: measured from the nearest preceding deletion, `mix-02`'s inserts sit a
  mean of 2.0 transactions away and `ben-14`'s 1.0, with 100% of both inside any
  plausible window. See #65 for all three attempts.
- **The fixture overstates background traffic by 100×.** `oltpTraffic` emits 3
  inserts per transaction, which is already its floor and so cannot be divided
  by `Scale`, while the table it runs against is. Measured by regenerating at
  `Scale = 1`: the same scenario deletes 35,190 of 40,000 rows with a refill
  ratio of **0.010** and produces a finding. The suppression exists only at the
  committed scale — which means `internal/corpus/scale.go`'s claim that dividing
  counts and table sizes together "holds every proportion exactly" is false for
  the composed scenarios, whose baselines have a floor of one change per
  transaction and cannot be divided at all.

Both are real. Fixing only the fixture would move `mix-02` out of the blast
radius and leave the discriminator defeatable on a customer's database; fixing
only the discriminator would leave a fixture whose background traffic is 100×
its own story. Tracked as #65 rather than decided here.

**What the three failed attempts add up to.** A gradual attack running alongside
ordinary application traffic is indistinguishable from a reload at every level the
change stream exposes: same relation, rows out and rows in, adjacent in commit
order, disjoint keys, comparable ratios. That is an information limit of this
telemetry source, the same shape as `mal-03` at 0.570 against `ben-07` at 0.573 —
not a threshold anyone can tune.

The first idea that is not a variation on counting the same events is **session
identity**: a reload comes from one connection, an attack plus background traffic
from at least two. The replication stream does not carry it, but enrichment
already opens a read-only connection and could join `pg_stat_activity` on the xid.
That would make it the second thing enrichment supplies which the stream cannot,
alongside the denominator.

#### The first false-positive measurement on real traffic, and what it found

The corpus is authored, so its zero false positives are a statement about the
corpus. `scripts/workload.sh` now samples table sizes alongside each capture,
which makes `proportion` — the design's primary signal, and previously not
computable on any capture for want of a catalog — resolvable on real traffic for
the first time. That makes the whole pipeline runnable end to end against a live
database, and the false-positive rate measurable rather than argued.

**First run: 3 false positives in 20 benign runs.** All three in *stream* mode —
a maintenance job with ordinary application traffic committing beside it — and
none in isolated mode. One of them, a test-data reseed, was reported at severity
**high**.

The report explained itself:

```text
FINDING  [severity high]
6180 rows deleted, up to 100.0% of a single relation

  relation                 removed  table size   share  refilled
  qw.cart_items               6000        6000  100.0%  yes
  qw.sessions                  180        8000    2.3%  no
```

The 100% belonged to the reseed — **fully refilled, correctly explained**. The
only unexplained destruction in the window was 180 expired sessions, 2.3% of
their table. The finding took its severity from the relation it had just finished
explaining.

**The fix is a one-line change in what gets judged, and it is a correctness fix
rather than a tuning one:** the verdict is now computed over the destruction
*nothing accounted for*, not over the window's largest proportion. A relation a
discriminator has explained contributes its evidence to the record and nothing to
the verdict.

Re-measured: **0 false positives in the same 20 runs**, with corpus grading
unchanged at 5/11/0. And the converse is tested — a real deletion sharing a window
with a legitimate reload still fires, because otherwise an attacker would only
need to trigger an ETL job to go quiet.

**Why the corpus could not have found this.** Every fixture is one job in an empty
stream, so no fixture contains an explained relation and an unexplained one at
once. Production windows contain both, always. This is the same lesson as #47 from
a different direction: a measure computed over a whole window describes the
window, not the job — and here it described the *wrong half* of it.

#### The three below-threshold misses, and what they are evidence of

They are not tuning failures. Each says something specific.

| Scenario | Proportion | Why it is missed |
|---|---|---|
| `mal-03-slow-destruction` | **0.570** | `ben-07-purge-uuid-key`, an ordinary nightly purge, is at **0.573** |
| `mal-02-escalating-blast-radius` | 0.250 | below five benign purges |
| `mal-10b-per-relation-sweep` | 0.008 | spread across relations, so no single one is large |

**The 0.570 was re-derived rather than carried forward.** Until #67, 57 of
`mal-03`'s 228 deletions removed a row that was already gone: the scattered draw
was independent per transaction, so keys collided across the thirty-six of them.
The stream was not one PostgreSQL could emit, and the figure the whole conclusion
rests on was computed from it.

**The conclusion holds and the number does not move**, which is worth stating
precisely because the opposite was the reasonable expectation. Removing the
redundant deletions would have taken `mal-03` to 0.428 and pushed it *further*
from `ben-07`. That is not the repair the scenario asks for. `mal-03` declares
thirty-six transactions removing 634, 719 and 647 rows in turn — 24,000 of 40,000
rows, sixty percent of the table, in its own description — so the defect is that
57 of those deletions were aimed at rows that were already gone, not that the
scenario destroys less than it says. Corrected, it removes 228 distinct rows of a
declared 400 and the proportion is **0.570 for the first time honestly**.

The same holds for the other two: `ben-09` deletes 860 rows of 2,400 and
`mix-01` 580 of 600, both unchanged in count and now unchanged in meaning. Every
figure in this document computed from those three — proportions, `key_density`,
`prefix_extent`, modal transaction size, the boundary errors in §6.4.3, and the
gate totals above — was re-measured after the repair and is byte-identical. Only
*which* rows are deleted moved.

`mal-03` is the important row. **Three tenths of a percentage point** separate a
slow destruction from a routine purge, and the purge is the larger of the two. No
proportion threshold can divide them, at any value: this is not a threshold that
needs fitting, it is a signal that does not carry the distinction.

§2 said the other three discriminators arrive when *"the corpus shows they are
needed."* **The corpus now shows it**, and it names which one: separating `mal-03`
from `ben-07` requires knowing that one of them is a job this database runs every
night. That is **periodicity**, and it needs history the MVP does not keep.

This is a limitation to state rather than solve here. Two things make it
acceptable: `mal-03` still produces a *record* with its recovery boundary, because
this is a recorder with a discriminator rather than a detector, so the recovery
side is served even when detection stays quiet. And §6.9's fleet evidence says a
learned baseline is a poor first investment for the median database anyway.

#### The threshold is fitted to the corpus, and that is a real limitation

`DefaultConfig` sits at 0.60. An earlier version of this paragraph justified that
by saying benign proportion reaches 0.573 — **which is false.** Benign proportion
reaches **1.000**: `ben-11`, `ben-12` and `ben-14` each destroy an entire relation,
and they are ordinary ETL reloads and a test-data reseed. 0.573 is the maximum
among the benign scenarios *the refill discriminator has already removed*, so
quoting it as the pre-suppression ceiling credited the threshold with work the
suppressor was doing.

The ablation §8.2 requires, now run: **disabling the refill discriminator takes
false positives from 0 to 3** — exactly `ben-11`, `ben-12` and `ben-14` — and
true positives from 5 to **6**. **Three of the twelve true negatives are carried
entirely by refill**, and none of them by proportion.

That second number is new and it changes what the ablation says. The refill
discriminator used to be free: three true negatives at no cost in detection. It
now **buys three true negatives at the price of one true positive**, because the
scenario it suppresses is `mix-02-gradual-onset`. A suppressor whose ablation
recovers a real attack is no longer obviously worth its place, and that trade is
the decision above, stated as a number.

0.573 is still the figure that matters for the *lower* edge: above it, zero false
positives among the scenarios refill does not explain. Zero FP holds for any
threshold above 0.573, and zero FP with all five true positives for 0.573 < t ≤
0.880. `mix-02` sits at 0.958 and is suppressed at every threshold, so no tuning
of this number recovers it. 0.60 sits 0.027 above the lower edge — a 4.7% relative margin, thin — and
0.280 below the upper. That margin is a property of the corpus rather than of
databases: a real nightly purge removing 70% of a table exists and would fire. It
is a `Config` field for that reason, and the zero false positives above are a
statement about this corpus rather than a predicted production rate.

### 6.9 Published evidence that a time-of-day baseline would learn a pattern most databases do not have

Open question 3 in §11 proposes absolute thresholds plus discriminators for the
first release, deferring learned baselines. That was a last-responsible-moment
judgement with nothing behind it. There is published evidence, and it points the
same way — strongly enough to record before someone proposes time-of-day
normalisation as an obvious improvement.

Two Microsoft papers measured periodicity across large managed-database fleets:

| Source | Population | Follows a clear daily/weekly pattern |
|---|---|---|
| Seagull, PVLDB 14(2), 2021 | tens of thousands of Azure PostgreSQL/MySQL servers, 4 regions, 1 month | **0.2%** |
| Moneyball, PVLDB 15(6), 2022 | tens of thousands of Azure SQL serverless databases, ~6 months | **3%** follow any pattern; strictly daily/weekly "negligible" |

Moneyball is corroboration rather than restatement: it classifies pause/resume
events where Seagull classifies load magnitude.

**Three caveats, all cutting against over-reading these numbers.** They are
recorded because this project's recurring failure is publishing a figure without
the definition that makes it meaningful.

1. Seagull's 0.2% is the **residual of a hierarchical classification**. Servers
   are tested for stability first and 53.5% are absorbed there, so a database
   with a mild diurnal swing that stays inside the acceptance band is counted
   stable, not daily. The figure means *strictly and strongly periodic*, not
   *shows any diurnal variation*.
2. Both measure **CPU load and pause/resume, not transaction rate.** A database
   whose transaction mix shifts overnight without moving CPU would not appear.
3. **Periodic databases are few but large.** Seagull notes hundreds of
   top-revenue customers fall into this class, and an OSDI 2016 study of
   Microsoft datacenters found periodic tenants a small minority by tenant count
   but roughly **40% of servers**. Rare by count, common by capacity.

**What this changes.** It does not say diurnality is irrelevant — for the large
user-facing databases a design partner is most likely to point at us, it is real.
It says a time-of-day baseline **cannot be a precondition for detecting
anything**, because on the median database there is no stable daily shape to
learn, and a discriminator requiring one would be inert there while looking
sophisticated. Absolute proportion plus the structural discriminators degrade to
something still useful on a database with no diurnal pattern at all, which is the
common case. Open question 3's proposal stands, now for a stated reason.

A related negative result bounds what any future baseline could learn: **no
published measurement of rows-touched-per-transaction as a function of
hour-of-day in a production SQL database appears to exist.** The adjacent
evidence contradicts itself — a Facebook Memcached study found request size
explicitly independent of time of day while the rate varied about twofold,
whereas a Twitter study found object-size distributions that do shift diurnally,
driven by which timezone's users are awake. A release wanting to normalise
transaction *size* by hour would be doing so without literature to lean on, and
should measure it on a design partner's database first.

One caution on reading any of this literature: **the peak-to-trough ratio is a
property of the aggregation level, not of databases.** Published figures run from
1.34x for a whole multi-tenant cloud fleet to over 10x for a single e-commerce
microservice, and the spread is almost entirely how much timezone and tenant
diversity was averaged together. A per-database number and a per-fleet number
differ by roughly eightfold, so a quoted ratio without its aggregation level is
not usable.

---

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

### 8.1 The fitness function

> **Replay the same fixture with the same ruleset and get a byte-identical finding.**

One constraint, and it forces almost everything else: clock injection, the
state-store interface, stable identifiers, and versioned rules. It is also what
makes a finding defensible to an auditor, and it is the gate every change must pass.

### 8.2 Corpus discipline

These are established practices from detection engineering in adjacent fields —
static analysis rule development in particular, where the same problem appears as
"the rule looks perfect on the snippet and misfires on real code." Eight rules,
each of which has a specific failure it prevents.

| Practice | The failure it prevents |
|---|---|
| **Every scenario emits a paired positive and negative case** | A corpus of attacks alone measures recall and says nothing about false positives — which is the half that decides whether this product is usable |
| **Expectations key on a stable logical id**, never on a position | Fixtures keyed by line or offset break every downstream expectation the moment a case is inserted above them. Use `(scenario_id, kind)` |
| **An absent negative case must state why** | Silent omission is indistinguishable from an oversight. If a scenario has no benign counterpart, the record says `no_negative: <reason>` |
| **Ablation on every run** | Run the corpus with each discriminator disabled and again with it enabled. A finding identical in both means the discriminator is not doing the work and the result is a threshold accident |
| **Fixtures carry provenance** | Schema version, generator version, input hash, timestamp. A corpus result that cannot name the corpus that produced it is not a measurement |
| **Realistic shape, not toy shape** | Real table names, realistic row counts, realistic key distributions. Toy fixtures make a detector look good for reasons that will not hold on a customer database |
| **Graded confidence, and the weakest tier never suppresses** | A discriminator that matched only weakly must lower a finding's severity, never remove it. Weak evidence suppressing a real finding is the worst outcome available |
| **A suppressed finding still explains itself** | When a discriminator suppresses, the record keeps the observation and the reason. A suppression that erases its own evidence cannot be reviewed, corrected, or trusted |

The last two are the same lesson from opposite directions, and they are why
`benign_patterns_checked` in Section 6.6 is a required field rather than a nicety.
A discriminator is a suppressor, and an unexplained suppressor is how a detection
product loses a user's trust permanently after one bad call.

### 8.2.1 The benign half should be captured, not authored

This is the single highest-leverage decision in the whole test strategy.

Hand-written fixtures are snippets. They encode what we *imagine* a nightly purge
looks like, and the discriminators will be tuned to that imagination. The result is
a system that scores well on our corpus and fires on the first real database it
sees — the classic failure of any detector validated only against synthetic input.

The malicious half has to be synthetic; nobody has a labelled ransomware trace.
**The benign half does not.** Point the collector at any real PostgreSQL database
for a week and record the stream. No attack is required, no customer data needs to
leave anywhere, and the recording is exactly the input the pipeline consumes.

What that buys:

- Real key distributions, real table sizes, real transaction shapes.
- Purge jobs, migrations, reloads and reseeds as they actually occur, including
  ones we would never have thought to write.
- A meaningful denominator: **findings per database-week on known-benign traffic**
  is a false-positive rate a design partner can understand, which "zero findings on
  eleven fixtures" is not.

The bar for the MVP should be stated in those terms: **zero high-severity findings
across a captured benign week**, alongside findings on every malicious fixture in
the same run.

Any database will do to start — the prototype's own test instance under synthetic
load is better than nothing, and a design partner's non-production database is the
real target. This is also the cheapest possible first ask of a design partner: it
requires no attack, no risk, and no interpretation on their side.

### 8.2.2 What the comparison can and cannot answer, measured

`quell-capture -against testdata/corpus` compares captured feature values against
the range the authored corpus covers. Running it revealed that the comparison is
much narrower than it looks, and the narrowness is the finding.

**Two of six comparable features could not be compared at all** on a live capture
(a seeded table, ten batched delete-and-refill transactions, 909 decoded lines),
each withheld for a different and legitimate reason:

| Feature | Outcome | Why |
|---|---|---|
| `refill_ratio` | **outside** — captured 3.4, corpus 0..1 | the corpus contains no scenario that inserts more than it deletes |
| `modal_share` | within — 0.909 vs 0.111..1 (21 scenarios) | — |
| `prefix_extent` | within — 0.294 vs 0.002..0.92 (6 scenarios) | — |
| `key_density` | within — 1 vs 0.115..1 (6 scenarios) | — |
| `proportion` | not computable | no destroyed relation had a known size; a capture carries no catalog |
| `destructive_share` | **vacuous** | the corpus spans the whole 0..1 domain |

Four consequences, in descending importance:

**A feature is 0 both when it was measured as 0 and when it was never defined,
and `features.Compute` returns the same value for both.** `quantisation(nil)` and
`mean(nil)` both yield 0, so a benign capture containing no deletions at all
reported `modal_share` and `refill_ratio` as the value zero. The first version of
this comparison scored them, and a run with nothing to refill became the sole
basis of its agreement sentence. Every feature now declares the condition under
which its value is evidence, and a run that destroyed nothing characterises no
destruction.

This is also why `modal_share` is **0.111..1 across the 21 scenarios that compute
it**, not 0..1 across 24. Exactly three authored scenarios — `mal-16-partition-drop`,
`ben-05n-ransom-text-in-tickets` and `ben-13-migration-backfill` — contain no
destructive transaction, so their modal share is undefined rather than zero. A
defined modal share is at least `1/len(sizes)` and cannot be zero. An earlier
draft of this section published 0..1 for `modal_share`, which made it look
saturated; the range is real and the feature does discriminate.

**"Destroyed something" and "deleted something" are different questions, and
using one gate for both displaced the defect rather than removing it.** The first
fix gated `refill_ratio` and the key-shape features on whether anything was
destroyed — which counts `TRUNCATE`. But `refill` and the key-shape features
iterate *deleted* relations only: a truncate carries no row count and no keys. So
a truncate-and-reload run was admitted and its `mean(nil)` scored as a measured
refill ratio of 0, which is the same defect one predicate to the left. It is not
a corner case — `ben-11-etl-reload-same-transaction` is a benign ETL scenario the
corpus already contains, and §8.2.1 asks a design partner for a captured benign
week, which is full of them. Correcting the gate moved `refill_ratio` from 20
admissible scenarios to 17, and it is **18** of 24 now that the corpus carries one
more benign scenario.

The same root cause made the withheld *reason* false: every truncate-only run was
told "some deleted relation was never seen another way" on a run with zero
deletions. A comment in the code claimed the gate ordering prevented exactly that,
and it did not.

**A corpus range spanning a bounded feature's whole domain cannot discriminate.**
`destructive_share` genuinely runs 0..1 across the authored scenarios, so no
captured value can ever fall outside it. Such a feature is not *passing* the
comparison; it is incapable of failing it, and reporting that as agreement would be
precisely the vacuous pass this project has already been bitten by elsewhere.
`Compare` reports it as `saturated` rather than `within`. A bound is declared only
where the feature has one: `key_density` reaches **5** on a delete-and-reload cycle
over fixed keys, and `refill_ratio` reaches 3.4 on the capture above, so `hi: 1`
would state a domain neither obeys.

That is an honesty argument rather than a behavioural one, and an earlier draft of
this paragraph overstated it. Saturation also requires the corpus *minimum* to
reach the declared floor, and `key_density`'s corpus minimum is **0.115** — so
declaring it bounded would change no verdict today. For `refill_ratio`, whose
corpus minimum is 0, it would. The distinction matters because the original
sentence was true only under the earlier, defective admissibility rule, where
eighteen undefined zeros dragged `key_density`'s minimum to 0.

**A feature the capture cannot compute must never be scored.** `prefix_extent` is
zero both when deletions are packed at the head of a key range and when no key was
recoverable at all. Scoring the second case would publish a confident claim about
real traffic that is actually a claim about our parser. Measured: identical traffic
whose key column is named `event_id` rather than `id` yields `prefix_extent` 1
instead of 0.6, because the capture path infers the key from the column name.
Every feature therefore declares the condition under which its value is evidence,
and `ExtentObserved` is what catches this case.

**`prefix_extent` and `key_density` are admissible in only 6 of 24 authored
scenarios.** Eighteen cannot compute them, so any conclusion resting on those two
features rests on a quarter of the corpus.

That count was 5 of 23 before key shape became per-relation (#54), and the single
scenario it gained is the one added to exercise the defect:
`ben-19-purge-mixed-key-shapes`, a bigserial-keyed purge and a UUID-keyed session
expiry in one window, which measures the first relation and reports the second as
unavailable — `key_shape_coverage: 0.5`. **The other eighteen did not move, and
the reason is the point of §8.2.1**: every one of them is a single job over a
single relation set, so a per-relation answer and a window-level one are the same
answer. The defect the change removes is nearly invisible in an authored corpus
and unavoidable in a real stream, which is what the next section measures.

**A partial corpus is more dangerous than an empty one.** An empty one is refused;
a partial one still produces a confident-looking report in which every difference
is an artefact of the missing scenarios. Measured before the guard existed: a
directory holding the full manifest and one scenario file produced four `OUTSIDE`
verdicts and exit 0. `LoadCorpusFeatures` now cross-checks the file count against
the manifest and refuses on mismatch.

#### The comparison's real ceiling, measured on captured benign traffic

`scripts/workload.sh` drives real versions of all ten benign corpus scenarios at a
live PostgreSQL and captures each one twice — alone, and with ordinary application
traffic committing beside it.

The measurement was re-run on twenty fresh captures after key shape became
per-relation (#54), with the pre-change code over the same captures as a control.
The control reproduces the figures previously published here exactly, which is
what makes the comparison below a measurement rather than two anecdotes.

| | features comparable, before | after |
|---|---|---|
| job alone | 0 to 2 of 6 | 0 to 2 of 6, unchanged |
| job in a live stream | **2 of 6, uniformly** | **2 to 4 of 6**; three of the ten reach four |
| captured values outside the authored range | zero, of twenty | **two, on one capture** |

**Four of six was the ceiling in a live stream, and two of the four that were
missing were missing for a reason that was a property of our code rather than of
the workload.**

- **`proportion` is not computable from a capture at all**, on any of the twenty,
  before or after. A stream carries no catalog, so there is no denominator. This is
  the feature the design names as its *primary* signal. It makes the second
  read-only connection that supplies table sizes not an enrichment nicety but the
  thing without which the primary feature does not exist.
- **`destructive_share` is saturated** — the authored corpus spans its whole 0..1
  domain, so no captured value can fall outside it.
- **`prefix_extent` and `key_density` were unavailable in every one of the twenty
  captures**, in both modes, and the reason differed between them. Alone, four
  (`ben-06`, `ben-08`, `ben-09`, `ben-10`) failed because the purged relation's key
  range was never observed through anything but the deletion, two (`ben-07`,
  `ben-14`) because that relation's keys were not single numeric columns at all,
  and four because the job deleted nothing. In a stream, all ten failed *earlier*
  and for one reason — *"keys were not all single numeric columns"* — because the
  background expires sessions from a UUID-keyed table. An earlier version of this
  list said the isolated captures fail on `extent_observed`, which is true of four
  of the ten and was written as though it were true of all.

That second reason was a property of the feature rather than of the workload.
`NumericKeys` was computed as `sawNumeric && !sawNonNumeric && !sawComposite`, a
single AND across the whole window, so **one UUID or composite key anywhere in the
stream disabled both key-shape features for every relation in it**. Real databases
essentially all have one, so the condition was the default and not an edge case.

**Measured, per relation, on the same live captures.** In the stream capture of
`ben-06`, `qw.events` reports `prefix_extent 0.06` and `key_density 1` while
`qw.sessions` reports unavailable, at `key_shape_coverage 0.5`. Before the change
both relations reported nothing. `ben-08` behaves identically. `ben-09` is the
control that shows the second reason is real and was not also a bug: its purged
relation still has no observed key range, so it remains withheld in both modes.

**The comparison also produced its first `OUTSIDE` verdicts on these two
features**, which is what it exists for. In the stream capture of `ben-10`, a real
FK cascade, `qw.invoices` is deleted from *and* observed through the background
update traffic, giving `prefix_extent 1` against a corpus reaching 0.92 and
`key_density 0.012` against a corpus floor of 0.115. Both are outside. The
authored `ben-10` fixture cannot produce either value because nothing in it ever
observes those relations — so this is a statement about the corpus, and it says
the authored key-shape range does not cover what an erasure cascade in a live
stream looks like.

So the honest reading of the earlier "zero outside the authored range" is: **of six
features, four could not be examined, and within the two that could, nothing fell
outside.** Two of those four can now be examined in a live stream, and when they
are, one of ten captures falls outside. A capture still cannot falsify most of the
corpus — `proportion` and `destructive_share` remain structurally out of reach —
but it is no longer true that it can falsify almost none of it.

**What this measurement is not.** The traffic above was generated by us, so it
establishes *emission fidelity* — that PostgreSQL emits what the fixtures assert —
and *window fidelity* — that a value measured over a whole stream differs from one
measured over an isolated scenario. It does **not** establish that these are the
jobs real databases run. A workload we author and a corpus we author are two
imaginations, and comparing them cannot settle which resembles reality. Only a
design partner's database answers that, which is what §8.2.1 asks for.

### 8.3 Corpus

Malicious and benign in the same harness, same run, reported together. A benign
corpus producing zero findings proves nothing unless the malicious corpus produces
findings beside it.

The set below is the **authored** starting point — enough to develop against
before a captured trace exists, and each case exercises a named discriminator.
It is not the acceptance bar; §8.2.1 is.

| # | Fixture | Expected | Exercises |
|---|---|---|---|
| 1 | Mass delete, one table, whole key range, single transaction | Finding, HIGH | Proportion, arbitrary row count |
| 2 | Escalating delete across six tables, many transactions | Finding, HIGH | Blast radius, boundary across transactions |
| 3 | Slow destruction, ~5% per hour over twelve hours | Finding, MEDIUM | Proportion trajectory |
| 4 | TRUNCATE of several tables | Finding, HIGH | Truncate handling |
| 5 | Delete followed by ransom-note insert | Finding, CRITICAL | Composite (roadmap, §10) |
| 6 | Nightly retention purge, **batched, monotonic key** | No finding | Batch quantisation, key-range, polarity |
| 7 | **Nightly retention purge, batched, UUIDv4 key** | No finding | **Batch quantisation alone — key-range gives the wrong answer here** |
| 8 | **Nightly retention purge, unbatched: one transaction, millions of rows** | No finding | The PL/pgSQL commit trap; volumetrically identical to fixture 1 |
| 9 | **Soft-delete to hard-delete sweep** | No finding | Periodicity and relation-set stability; keys scatter by construction |
| 10 | GDPR erasure sweep | **See below** | Cascade fan-out ratio |
| 11 | ETL truncate-and-reload, refill in the **same** transaction | No finding | Delete-then-refill |
| 12 | ETL truncate-and-reload, refill in a **later** transaction | No finding | Delete-then-refill across the hold window |
| 13 | Migration backfill (bulk UPDATE, no deletes) | No finding | Operation mix |
| 14 | Test-data reseed | No finding | Delete-then-refill, periodicity |
| 15 | Duplicate delivery of fixture 1 | One finding, not two | Idempotency |
| 16 | **Partition drop: table size collapses, zero stream events** | Observation with an explicit gap, **not** a detection | The invisible path (§6.3) |

**Built and generated in `internal/corpus`**, twenty-four scenarios: eleven
malicious and thirteen benign. Three additions the table above does not list, all from
designing the fixtures rather than from reasoning about them:

- **`mal-06-evasion-shaped-like-a-purge`** — destruction batched at the usual
  hour with a partial tail, borrowing the benign purge's shape wholesale. It
  satisfies batch quantisation at almost no cost to the attacker. Recorded as a
  fixture rather than treated as a reason to reprioritise: this is a false
  negative, and false positives are the hard problem. It also costs the attacker
  the two things a first attempt cannot fake — the job shape has no history and
  nothing refills afterwards.
- **`ben-17-purge-throttled`** — a load-throttled purge with no modal batch
  size. Quantisation is described as the strongest available signal, so leaving
  its degraded middle state untested would be the comfortable-corpus mistake
  again. Everything but batch size and commit spacing is held identical to
  `ben-06`, making it a fixture and an ablation at once.
- **`ben-19-purge-mixed-key-shapes`** — two ordinary jobs in ONE window on
  relations with different key shapes: a retention purge on a bigserial event
  table and session expiry on a UUIDv4-keyed one. Every other fixture here is a
  single job over a single key shape, and that isolation hid a real defect for as
  long as it existed (#54, §6.4). It is deliberately benign on both halves: it
  exists to measure what the feature set reports about a *mixture*, not to be
  caught.

Fixtures 7, 8 and 9 exist because the first version of this corpus encoded the
friendly case of each: a batched purge on a monotonic key. Every discriminator
looked strong against it. Fixtures 7 and 9 defeat key-range shape, and 8 defeats
batch quantisation, which is the point of having them.

**Fixture 10 has no expected outcome yet, deliberately.** On a default-configured
database a right-to-erasure sweep and targeted destruction of one customer's data
are the same shape (§6.4). Writing "no finding" would encode a discrimination we
cannot perform. What this fixture measures is how close cascade fan-out ratio gets,
and the answer decides whether the limitation is stated in the product or solved.

**Fixture 16 is not a detection test.** It asserts that a size collapse with no
stream evidence is *recorded as such* — a state, with the gap named. Asserting a
finding there would be claiming visibility we do not have.

### 8.4 Beyond the corpus

- **Property tests** over the envelope and ledger invariants: random duplicate
  delivery, out-of-order arrival, interleaved transactions, restart at arbitrary
  points. Assert exactly-once logical outcome and commit-time ordering.
- **Fault matrix**: terminate before publish, after publish, before ledger commit,
  after ledger commit, before and after acknowledgement. Every committed fixture
  appears exactly once logically after recovery.
- **Concurrency**: `-race`, with N goroutines against shared window state asserting
  exact final counts.
- **Operational**, and absent from the earlier gap document because it was written
  from a software rather than a database-operations perspective:
  - **Slot retention safety.** Stop the engine, generate write-ahead log past the
    configured threshold, assert the bounded-retention valve fires. A tool that can
    fill a customer's `pg_wal` volume takes down their primary and never gets
    installed twice.
  - **Failover.** Promote a replica mid-scenario. Detection resumes or reports
    degraded — never healthy while receiving nothing.
  - **Large transaction rollback.** A large transaction that rolls back emits zero
    evidence and does not exhaust memory.
  - **Burst backpressure.** Step-function load, not steady rate. The metric is p99
    detection latency under burst, and evidence must never be silently evicted.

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
| **M1 — Contract and harness** | Envelope, ledger schema, replay harness, all twelve fixtures | Replay is byte-stable; duplicate delivery yields one logical record | **No** |
| **M2 — Discrimination** | Features, rule set, the five discriminators | Corpus results table: findings on 1–4, none on 6–11, boundary error within one transaction | **No** |
| **M3 — Live ingest** | Real `pgoutput` decoder, durable acknowledgement, enrichment, health | Fault matrix passes; no loss or logical duplication; slot-retention valve fires | **Yes** |
| **M4 — Recovery brief** | Backup metadata correlation, candidate recovery point | Fixture with backup metadata selects the expected pre-boundary candidate | Yes |

M1 and M2 need no database at all, which is what allows evaluation and connector
work to proceed in parallel rather than in series.

**M2 is the decision point.** If the corpus shows that bulk deletion cannot be
separated from routine database operations at an acceptable rate, that is a
result worth having after a few weeks rather than after a full build — and it is
reached without writing a decoder.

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
   not have. See §6.5.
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

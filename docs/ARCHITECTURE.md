# Quell — architecture

> Companion to [`MVP-DESIGN.md`](MVP-DESIGN.md), which carries the reasoning.
> This document is the picture and the component contracts.

## One picture

Quell runs as the detection stage inside the dbwatch platform. The platform owns
the database connections and the acknowledgements; Quell owns evidence and
judgement. `[planned]` marks what is designed but not yet built — see
[`design/integration.md`](design/integration.md).

```text
   PostgreSQL primary                         MySQL
        │                                       │
        │ logical replication                   │ binlog
        ▼                                       ▼
  ┌──────────────────────────────────────────────────────┐
  │  CDC CONNECTOR LAYER          (dbwatch — not Quell)  │
  │  owns the slots · owns the acknowledgement           │
  └───────────────────────┬──────────────────────────────┘
                          │ DBWatchEvent
                          ▼
  ┌──────────────────────────────────────────────────────┐
  │  EVENT BUS  — Redis Streams / in-process             │
  └───────────────────────┬──────────────────────────────┘
                          │
        ══════════════════╪══════════════ QUELL ═════════
                          ▼
                  ┌───────────────┐
                  │ 1 subscribe   │  events -> envelope,
                  │   [planned]   │  grouped by transaction
                  └───────┬───────┘  a FORMAT boundary, not an
                          │          engine one — the bus is
                          │          already neutral
                          ▼
                  ┌───────────────┐
                  │ 2 ledger      │  idempotent append-only
                  └───────┬───────┘  (durable: not yet — #102)
                          ▼
                  ┌───────────────┐ ◄──── table size [not built — #103]
                  │ 3 enrich      │
                  └───────┬───────┘
                          ▼
                  ┌───────────────┐
                  │ 4 features    │  proportion, key shape, refill,
                  └───────┬───────┘  batching, trajectory
                          ▼
                  ┌───────────────┐
                  │ 5 rules       │  DESCRIBE, never decide
                  └───────┬───────┘  no threshold · no suppression
                          ▼
                  ┌───────────────┐
                  │ 6 signal      │  evidence + attributes
                  └───────┬───────┘  NEVER silence
        ══════════════════╪═══════════════════════════════
                          ▼
            Scoring Engine ─► Incident Manager
            + attack events from the recovery side
```

```mermaid
flowchart TD
    PG[(PostgreSQL)]
    MY[(MySQL)]
    PG -->|logical replication| C[CDC connector layer<br/>dbwatch · owns slot + ack]
    MY -->|binlog| C
    C -->|DBWatchEvent| B[Event bus<br/>Redis Streams / in-process]
    B --> SUB[1 subscribe<br/>group by transaction<br/>PLANNED]
    SUB --> L[2 ledger<br/>idempotent · durable pending #102]
    L --> E[3 enrich]
    SZ[/table size · NOT BUILT #103/] -.-> E
    E --> F[4 features]
    F --> R[5 rules<br/>describe, never decide]
    R --> O[6 signal<br/>evidence + attributes<br/>never silence]
    O --> SC[Scoring engine]
    SC --> INC[Incident manager]
    ATT[/attack events · recovery side/] --> SC
    FX[/fixtures NDJSON/] -.replay.-> L
```

**No stage of Quell knows which engine produced an event.** The connector layer
normalises PostgreSQL and MySQL into one event type before the bus, so stage 1
groups events into transactions without caring which database they came from, and
everything downstream operates on the engine-neutral envelope. `DBWatchEvent`
carries `source_db_type`, so a rule that genuinely needs to know can ask — neutral
is the default, not a restriction.

That is why MySQL is not a second product and, in this shape, not even a connector
project: it is already on the bus.

## Code layout

Every row below names a package that exists, except the two marked as not existing. The table previously
listed `internal/source/postgres` — the decoder lives at `internal/pgoutput` and
never had that path — and omitted six packages that had been merged, which is the
same staleness the README's package count had. A layout table that names
directories a reader cannot `cd` into is worse than no table.

| Path | Role | Engine-specific? |
|---|---|---|
| `internal/evidence` | The envelope, identity, validation, wire format | **No** — nothing here may be |
| `internal/capture` | Recorded `test_decoding` output to envelopes. **Measurement instrument, not the connector** | Yes, deliberately |
| `internal/features` | Feature vectors from envelopes alone; the separation report | No |
| `internal/boundary` | Boundary-error measurement; late is a hard gate, early is graded | No |
| `internal/declared` | Matching a run against jobs the customer told us about | No |
| `internal/ledger` | Accepted evidence, idempotent on `logical_id`; the sole authority on what may be acknowledged | No |
| `internal/ledger/ledgertest` | Conformance suite every ledger implementation must pass | No |
| `internal/corpus` | Scenario builder, key distributions, expectation schema, manifest | No |
| `internal/replay` | Runs recorded evidence through the pipeline; deterministic `Result` | No |
| `internal/source` | The `Source` interface: the boundary between Quell and an engine | No |
| `internal/source/fixture` | Replays recorded envelopes. Implementation #1 | No |
| `internal/pgoutput` | `pgoutput` wire decoder and envelope assembly. Refuses any message it cannot fully consume | Yes |
| `internal/replication` | The live replication connection, over `pgx/v5/pgconn`. The only package that opens a socket | Yes |
| `internal/pipeline` | Joins a source to the ledger; a position is acknowledged only once the ledger durably holds it | No |
| `internal/retention` | What a replication slot is holding, and whether that is safe. Observes; never acts | Yes |
| `internal/enrich` | Comparing a window against what came before it | No |
| `internal/rules` | The decision stage: findings, suppression, gaps, verdict identity | No |
| `internal/source/dbwatch` | Subscribes to the dbwatch event bus and groups events into transactions — the third `Source`. See [`design/integration.md`](design/integration.md) | No — the bus is already engine-neutral |
| `internal/source/mysql` | Binlog decoder — **does not exist**, and is unlikely to: MySQL reaches Quell through the dbwatch bus instead | Yes |
| `cmd/quell-replay` | Replays a fixture file or directory, prints canonical JSON | No |
| `testdata/envelopes` | Golden structural fixtures, generated | No |
| `testdata/corpus` | Behavioural corpus and its manifest, generated | No |

**In deployment, that boundary is the dbwatch event bus**, which already normalises
PostgreSQL and MySQL into one event type. Quell subscribes to it rather than
decoding an engine directly, which makes the engine-neutrality above the source
boundary a fact about the running system rather than an intention. What that
integration costs and what was verified about it is in
[`design/integration.md`](design/integration.md).

Adding MySQL or MariaDB means adding one package under `internal/source`. It must
not require a change to `evidence`, the ledger, features or rules — and if it
does, the envelope contract is wrong rather than the engine being awkward.

`Checkpointer` is deliberately a separate interface from `Source`. A fixture
source has no checkpoint to keep, and forcing one on it would be a method that
exists only to return nil. A live source that acknowledges a position it has not
durably retained creates a silent gap, so that rule is enforced where it applies.

## Stages

| # | Stage | In | Out | Engine-specific? |
|---|---|---|---|---|
| 1 | **decode** | replication byte stream | `TransactionEnvelope` | **Yes** |
| 2 | **ledger** | envelope | accepted, deduplicated evidence | No |
| 3 | **enrich** | evidence + side inputs | evidence with table size and actor | Adapters only |
| 4 | **features** | evidence | `FeatureSnapshot` per transaction and window | No |
| 5 | **rules** | features + `rules.yaml` | verdict with reason codes | No |
| 6 | **finding** | verdict + evidence refs | `Finding` | No |

**The extensibility test:** a new signal must land in stages 3–5 only. If it forces
a change to the envelope or the ledger, the contract is wrong. Every roadmap item in
`MVP-DESIGN.md` §10 is checked against this.

## The two side inputs

Both ride a single read-only SQL connection. Neither installs anything on the
database host, which is what preserves the agentless story the product depends on.

That connection is `cmd/quell-sizes`, and it is a SEPARATE COMMAND rather than a
flag on `cmd/quell` for a reason worth keeping: the decision path holds no
database connection, so the same NDJSON in gives the same finding out, and a
finding stays defensible months later. Sampling is the one job that must consult
the outside world, so it happens out here and leaves behind an ordinary file that
replays.

For a long time this section described a connection that did not exist — the CLI
took sizes as *input* and nothing in the tree produced them (issue #103).

| Side input | Source | Answers | Failure mode |
|---|---|---|---|
| **Table size** | `pg_class.reltuples` — **not** `n_live_tup`, measured below | *What proportion of this table was removed?* | Estimate goes stale; an unvouched denominator may not produce an all-clear (§ below) |
| **Attribution** | `pg_stat_activity.backend_xid` joined to the envelope's `xid` | *Who did it?* | Short transactions are missed. Report `unknown`, never guess |

Proportion is the primary signal. **A row count without a denominator is not a
signal** — 400,000 rows is 92% of one table and 0.4% of another.

## The replay path

Replay injects at the **envelope boundary**, bypassing stage 1 entirely:

```text
fixtures (NDJSON envelopes)
        │
        ▼
   [2 ledger — in-memory]  ──►  [3 enrich — fixture-supplied]  ──►  [4] ──► [5] ──► [6]
        │
   injected clock (commit time from the fixture, never the wall clock)
```

Three consequences, and they are the reason the envelope is the first thing to
freeze:

1. **Detection work needs no database.** Milestones M1 and M2 run entirely on
   fixtures, in parallel with connector work rather than behind it.
2. **Determinism is structural, not aspirational.** The same fixtures plus the same
   ruleset produce a byte-identical finding, because nothing downstream of stage 1
   can read a clock or a network.
3. **The envelope is the contract everything else negotiates through.** Get it
   wrong and both the live path and the test path need reworking.

## Concurrency

```text
source A ──► [decode → ledger → … → finding]   single writer, commit order preserved
source B ──► [decode → ledger → … → finding]   independent, runs in parallel
```

**Single writer per source. Parallelism across sources, never within one.**

Commit order is what makes the boundary meaningful and replay deterministic.
Parallelizing inside a source destroys both, and cannot be retrofitted without a
rewrite. This is the one constraint in the design that is not negotiable later.

## Deployment shape

**Today — one process, one binary:**

```text
┌──────────────────────────────────────────┐
│  quell                                   │
│    decode → ledger → enrich → features   │
│           → rules → finding              │
│                                          │
│    ledger: SQLite (single file)          │
│    state:  in-memory                     │
└──────────────────────────────────────────┘
```

**Later, if a network zone or a second engine instance requires it** — the seams
already exist, so this is a substitution rather than a redesign:

```text
┌────────────┐   envelopes    ┌──────────────────────┐
│  collector │ ─────────────► │  engine              │
│  (zone A)  │   transport    │  ledger: PostgreSQL  │
└────────────┘                │  state:  shared      │
                              └──────────────────────┘
```

What makes that substitution cheap: transport is already an iterator of envelopes,
the ledger is already behind `LedgerRepository`, and state is already behind
`StateStore`. What makes it unnecessary today: there is one source and one process,
so transport is a channel and state is a map.

See `MVP-DESIGN.md` §2 for the full seam table and the rule that governs it — build
the seam, put the simplest implementation behind it, and never add an interface for
a thing that does not exist yet.

## State ownership

Every piece of mutable state has exactly one owner and one required property.
Ambiguous ownership is how a checkpoint ends up ahead of the evidence it claims
to describe.

| State | Owner | Required property |
|---|---|---|
| Source position | Durable checkpoint | **Never ahead of accepted evidence** |
| Transaction evidence | Ledger | Append-oriented, idempotent, replayable |
| Table estimates | Enrichment | An all-clear requires a denominator the caller vouches for; otherwise undecidable |
| Rolling window features | Window state | Deterministic and ordered, per source |
| Detection policy | Ruleset | Versioned, and the version is stamped on every result |
| Findings | Finding store | Traceable to evidence and to a ruleset version |

## What this sensor covers, and what it does not

Quell is one sensor. Stating its coverage boundary in the architecture prevents
the transaction stream from being presented as general database-ransomware
coverage, which it is not.

| Attack or failure path | Primary evidence source | Quell |
|---|---|---|
| Committed destructive DML (`DELETE`, `TRUNCATE`, overwrite) | **Quell** | **Direct coverage** |
| Schema or permission change (`DROP TABLE`, partition drop, `GRANT`) | Database audit or catalog history | **None from the stream — measured: zero events.** Size sampling can notice the collapse and report a gap |
| Read-only theft (`SELECT`, `COPY TO`) | Audit, proxy, or network telemetry | **None** — the log carries writes |
| Service stopped, files encrypted externally | File and block inspection, service health | **None directly** — but supplies the last clean committed transaction before the source fell silent |
| Snapshot, backup, or cloud resource deletion | Cloud and backup control-plane audit | **None** |

Each row that Quell does not cover is a row where some other sensor already does.
The design intent is that these correlate into one recovery decision — by time,
scope and provenance — rather than that Quell grows to cover all five.

## Where the risk actually is

Worth stating on the architecture page, because the diagram makes the pipeline look
like the hard part and it is not.

| Component | Difficulty | Why |
|---|---|---|
| decode | Medium | Protocol work, well-specified, testable against fixtures |
| ledger | Medium | Idempotency and acknowledgement ordering must be exactly right |
| features | **Low** | Arithmetic over evidence |
| **rules / discriminators** | **High** | Separating an attack from a DBA doing their job is the entire product |
| finding | Low | Serialization |

Detecting a large deletion is roughly forty lines. **Not firing on the fifty
legitimate ones is the work.** `MVP-DESIGN.md` §3 and `design/features.md` §6.4 are the sections that
matter most.

### The denominator, and why silence needs one you can vouch for

Every proportion in this system divides by a table size the change stream cannot
supply, and that number is the quietest way the product can be wrong.

Measured, on a 1000-row table emptied by one transaction:

| denominator | verdict | exit |
|---|---|---|
| none | undecidable | 3 — loud |
| **2000 (a stale-high estimate)** | **no finding — below threshold** | **0 — an all-clear** |
| 1000 (exact) | finding, high | 2 |

Sampling before the window is the documented usage and a stale-high estimate is
what it produces, so that middle row is not operator error. **A denominator twice
the truth halves every proportion, and 50% sits below a 60% threshold.**

Two measurements decide the rest of the design:

**`reltuples`, not `n_live_tup`.** Same table, one transaction removing all 1000
rows:

    state                        n_live_tup  reltuples  exact
    after ANALYZE                      1000       1000   1000
    after deleting ALL 1000               0       1000      0

`n_live_tup` collapsing to zero is the mechanism behind *the more complete the
attack, the less the system says*. `reltuples` still reports the pre-destruction
size, which is what a denominator means here — its staleness is the property that
saves it.

**But the denominator is perishable.** Once autovacuum ANALYZEs the emptied table,
`reltuples` reads 0 as well. There is a race between Quell noticing destruction
and the database forgetting how big the table was, which is why a sampler must
**retain** what it read rather than re-derive it at verdict time.

**So: an all-clear requires a denominator the caller vouches for.** A *finding*
needs no permission — destruction is destruction whatever the divisor — but
silence is a claim about a proportion. Without `-sizes-counted`, a below-threshold
result is reported as `undecidable`, which is loud, rather than as an all-clear.

The blunt version is deliberate and its cost is measured: **15 of 20 benign
captures** flip from silent to undecidable when unvouched, and every capture with
live traffic beside the job flips, because real traffic always deletes something.
That is affordable today because nothing samples automatically — every caller
supplies exact counts and says so. **It stops being affordable the moment a
sampler exists**, and that is the trigger to replace the blunt rule with the
sharper one: not *is the denominator trustworthy* but *could its error change the
verdict*. Four rows of 2000 stays below any threshold even if the size is half
that; 1000 of 2000 does not. See issue #103.

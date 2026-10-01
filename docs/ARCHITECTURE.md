# Quell — architecture

> Companion to [`MVP-DESIGN.md`](MVP-DESIGN.md), which carries the reasoning.
> This document is the picture and the component contracts. **Everything drawn
> here is built and runs in `scripts/demo.sh`.** Nothing is marked planned; what
> is still open is in [`NEXT.md`](NEXT.md).

## One picture

Quell owns its replication slot. Every box below follows from that one decision.
The platform receives evidence and signals; it is never trusted to have made the
evidence durable, because an acknowledgement released before the evidence is on
disk leaves a hole in the record that nobody can see — and that is the defect
this design exists to remove.

```text
   PostgreSQL
        │ logical replication — a publication and a pgoutput slot Quell owns
        ▼
  ┌───────────────────────────────────────────────────────────────┐
  │  quell-stream                        owns the slot · owns the ACK
  │                                                               │
  │  1 decode     bytes ─► evidence.Envelope, one per commit      │
  │  2 ledger     append-only NDJSON, fsynced — and only THEN     │
  │               is the position acknowledged                    │
  │               reports what the slot is holding; never drops   │
  │               it; a lost slot is reported as a COVERAGE GAP   │
  └──────────────┬─────────────────────────────┬──────────────────┘
                 │ the ledger file             │ quell-publish
                 │ (direct path)               ▼
                 │              ┌─────────────────────────────┐
                 │              │ Redis Streams               │
                 │              │ dbwatch:events:<db_id>      │
                 │              │ the platform's bus format   │
                 │              └──────────────┬──────────────┘
                 │                             │ quell -bus (bus path)
                 ▼                             ▼
  ┌───────────────────────────────────────────────────────────────┐
  │  quell                                                        │
  │               consumer ledger (bus path only)                 │
  │  3 enrich     table size from -sizes, so a count has a        │
  │               denominator                                     │
  │  4 features   what the window did, per relation: deleted,     │
  │               rewritten, copied, refilled, truncated          │
  │  5 detectors  bulk deletion · bulk overwrite · bulk copy —    │
  │               each against the ceiling the customer           │
  │               declared for that table in -limits              │
  │  6 finding    one per detector: verdict, evidence, every      │
  │               check with its reason — and a Signal for each   │
  └──────────────────────────────┬────────────────────────────────┘
                                 │ one Signal per finding (SAD 5.3)
                                 ▼
                 ┌─────────────────────────────┐
                 │ quell-ui  (demo)            │
                 │ the platform's own page,    │
                 │ its endpoints answered      │
                 │ directly in place of the    │
                 │ scoring engine and the      │
                 │ incident manager            │
                 └─────────────────────────────┘
```

```mermaid
flowchart TD
    PG[(PostgreSQL)]
    PG -->|logical replication<br/>a slot Quell owns| QS

    subgraph QS[quell-stream — owns the slot, owns the ACK]
        direction TB
        D[1 decode<br/>bytes → one envelope per commit]
        L[2 capture ledger<br/>append-only, fsynced]
        D --> L
        L -.->|only after fsync| ACK[acknowledge position]
    end

    L -->|the ledger file · direct path| Q
    L -->|quell-publish| R[Redis Streams<br/>the platform's bus format]
    R -->|quell -bus · bus path| Q

    subgraph Q[quell]
        direction TB
        CL[consumer ledger<br/>bus path only]
        E[3 enrich<br/>table size from -sizes]
        F[4 features<br/>deleted · rewritten · copied · refilled, per relation]
        DET[5 three detectors<br/>bulk deletion · bulk overwrite · bulk copy<br/>each against the customer's ceiling in -limits]
        FIN[6 one finding per detector<br/>verdict · evidence · every check with its reason]
        CL --> E --> F --> DET --> FIN
    end

    FIN -->|one Signal per finding| UI[quell-ui · demo<br/>the platform's own page,<br/>standing in for scoring + incidents]
    FX[/fixtures NDJSON/] -.replay.-> CL
```

**Two paths, one evidence.** The direct path is the product: one process
captures, one judges, and the file between them is the record. The bus path is
the seam to the platform: `quell-publish` puts the same envelopes on Redis
Streams in the platform's event format, and `quell -bus` consumes them the way
the platform's components would. The demo runs both, and
`scripts/demo-validate.sh` checks that they agree. Nothing inside Quell needs the
bus.

**Three detectors, one stream.** Each asks a different question of the same
window — what was deleted, what was rewritten in place, what was copied in — and
each finding names the detector that raised it. All three run on every window,
and each decides against the ceiling the customer declared for that table.

A finding needs no permission; silence does. The deletion detector needs a
vouched table size or a ceiling, the overwrite detector needs a ceiling, and
without one they say *undecidable* rather than nothing. The copy detector
watches only the tables given a ceiling — every window inserts somewhere, and
the ceiling is what says which table should not receive a bulk load.

**What reaches the platform.** A finding is `HIGH`. A window Quell could not
judge — no ceiling declared, no denominator vouched for — is `INFO`, never
silence. A window inside every ceiling is recorded in full, with every check and
its reason, and raises nothing. Silence therefore means *judged and clear*, which
is the only thing silence is allowed to mean on a monitor.

A **coverage gap** is a signal too. When the slot is lost or gone,
`quell-stream -signal` writes `quell.coverage_gap` — `INFO`, confidence 1,
because the server said it — carrying the slot, the reason, when it was
observed, and the boundary Quell can vouch for: the last position its ledger
holds, on which lineage — a position means nothing outside one — with the
server's confirmed position beside it as server state (the ledger is written
before the acknowledgement, so the two can differ). The headline sentence and
the structured check are built from that one record. All of it is in the
identity;
each look is its own event, and grouping them into an episode is the platform's
correlation. It is removed when the slot is healthy. Silence from a source with
a gap is not evidence, and the platform can now see that rather than take it
from a terminal. It is reported at every exit and failed start — every window,
in the reference deployment — not while a connection is being retried; silence
as such is the platform's to notice, through a liveness expectation per source
([`design/integration.md`](design/integration.md) §12.2.1).

**No stage above `internal/source` knows which engine produced an event.** A
second engine is a second decoder below that line; nothing above it changes.
Only PostgreSQL exists.

## Code layout

Every row names a package that exists. The repository's gate
(`internal/corpus/published_test.go`) recomputes the counts in the README and
the review brief against the tree, so a table here that names a directory a
reader cannot `cd` into fails a test.

| Path | Role | Engine-specific? |
|---|---|---|
| `internal/evidence` | The envelope — one committed transaction, its identity, validation, wire format | **No** — nothing here may be |
| `internal/source` | The `Source` interface, the line between Quell and an engine; `Checkpointer`, kept separate | No |
| `internal/pgoutput` | PostgreSQL's `pgoutput` protocol → envelopes. Refuses any message it cannot fully consume | Yes |
| `internal/replication` | The live replication connection. The only package that opens a socket | Yes |
| `internal/retention` | What the slot is holding and whether that is safe. Observes, never acts; names a coverage gap | Yes |
| `internal/supervisor` | Keeps a source running across ordinary database failures | No |
| `internal/ledger`, `ledgertest` | Accepted evidence, idempotent on identity, fsynced. The sole authority on what may be acknowledged; a conformance suite every implementation passes | No |
| `internal/pipeline` | Joins a source to a ledger; acknowledges only what the ledger durably holds | No |
| `internal/bus` | The platform's event format on Redis Streams — publish and consume | No |
| `internal/source/dbwatch` | The bus consumer: envelopes reassembled from row events. A `Source`, not a `Checkpointer` | No |
| `internal/source/fixture` | Replays recorded envelopes. The first `Source` | No |
| `internal/enrich` | Table sizes, so a count has a denominator; a window compared with what came before it | No |
| `internal/features` | What a window did, per relation. No threshold lives here | No |
| `internal/rules` | The three detectors, the declared ceilings, the verdicts, and the identity of a finding | No |
| `internal/signal` | A finding in the platform's signal shape (SAD 5.3) | No |
| `internal/replay` | Deterministic replay of recorded evidence; a `Result` with no wall clock in it | No |
| `internal/corpus` | The labelled scenarios, benign and malicious, and the gates that keep published numbers honest | No |
| `internal/capture` | A measurement instrument: recorded `test_decoding` output → envelopes. Not the connector | Yes, deliberately |
| `internal/window` | Where one judged run of a stream that never ends closes and the next begins. Cut on commit time; review lets a late reload explain a finding already on the record | No |
| `internal/judge` | One window in, findings out. No clock, no connection | No |
| `internal/minimize` | Row contents removed before the ledger; keys kept, non-integer key values hashed. Changes no finding, and the corpus proves it | No |
| `internal/coverage` | A lost or missing slot as a finding. The boundary is the ledger's last accepted position, never the server's | Yes |
| `internal/sizes` | `pg_class.reltuples` per published relation, and when PostgreSQL last computed it; -1 is absent, never zero | Yes |
| `internal/windower` | The ledger becomes judged windows; saves through the agent protocol and raises the acknowledgement floor on acceptance | No |
| `internal/protocol` | `api/agent/openapi.yaml` as Go types. The JSON field names are the contract | No |
| `internal/agent` | The forever loop: stream, judge, heartbeat, observe, with the server-floor acknowledgement rule. The only package that speaks HTTP | No |

| Command | What it is |
|---|---|
| `cmd/quell-stream` | The connector. Owns the slot and the acknowledgement; writes the capture ledger; reports retention |
| `cmd/elastio-dbmon-agent` | The customer-side process (the `quell-agent` of earlier releases): connector and detectors in one, for ever, reporting judged windows to a server. With `ELASTIO_DBMON_ED_ADDR` set, asks the encryption detector beside it about each window's rewritten values ([`design/agent.md`](design/agent.md), "Content analysis"). See **The agent** below |
| `cmd/quell` | The detectors. Judges a ledger — a file, or the bus with `-bus` — one finding per detector; `-json`, `-signal` |
| `cmd/quell-publish` | Capture ledger → Redis Streams, in the platform's format |
| `cmd/quell-ui` | The demo's incident view: the platform's own page, its endpoints answered directly |
| `cmd/quell-classify` | Gathers the values a window rewrote, for a content analyser to read. Asks nothing itself — see [`design/integration.md`](design/integration.md) 12.8 |
| `cmd/quell-ask-ed` | Asks Elastio's encryption detector about what `quell-classify` gathered — over ED's gRPC contract, against its published image (`scripts/ed-server.sh`) — and writes the verdicts `quell -encryption` reads. The only command that calls out, and it is not on the decision path |
| `cmd/tools/*` | Lab instruments that measure and never ship — [`cmd/tools/README.md`](../cmd/tools/README.md) |

`Checkpointer` is deliberately a separate interface from `Source`. A fixture
source has no checkpoint to keep, and forcing one on it would be a method that
exists only to return nil. A live source that acknowledges a position it has not
durably retained creates a silent gap, so that rule is enforced where it applies
— in `quell-stream`, and nowhere downstream of it.

## Stages

| # | Stage | In | Out | Engine-specific? | Runs in |
|---|---|---|---|---|---|
| 1 | **decode** | replication byte stream | `evidence.Envelope`, one per commit | **Yes** | `quell-stream` |
| 2 | **ledger** | envelope | accepted, deduplicated, durable evidence; the acknowledgement follows | No | `quell-stream`; `quell` again on the bus path |
| 3 | **enrich** | evidence + `-sizes` | a denominator per relation | No | `quell` |
| 4 | **features** | evidence | per-relation counts: deleted, rewritten, copied, refilled, truncated | No | `quell` |
| 5 | **detectors** | features + `-limits` | a verdict per detector, with every check and its reason | No | `quell` |
| 6 | **finding** | verdict + evidence refs | `Finding`; a `Signal` per finding | No | `quell` |

**The extensibility test:** a new detector lands in stages 4–5 only. If it forces
a change to the envelope or the ledger, the contract is wrong. The second and
third detectors passed it: each was a feature plus an evaluator, and the ledger
did not change.

## The one side input

The stream carries no table sizes, and a proportion needs one. Sizes arrive as a
file — `-sizes`, with `-sizes-counted` when they are exact counts rather than
estimates — and **the decision path holds no database connection**: the same
NDJSON in gives the same finding out, so a finding is still defensible months
later. Sampling is the one job that must consult the outside world, so it
happens outside `quell` and leaves behind an ordinary file that replays.

No sampler is built (#103). The demo counts exactly, before and after each
window. A production sampler would read `pg_class.reltuples` — **not**
`n_live_tup`, for the reason measured below.

There is a second, optional side input of the same shape: a content analyser's
verdict on the values a window rewrote. `quell-classify` gathers them,
Elastio's encryption detector answers (asked by `quell-ask-ed`), and
`quell -encryption` reads the answer as recorded evidence. It RAISES and never silences, and it is what lets the
overwrite detector reach a verdict on a table nobody declared a ceiling for
([`design/integration.md`](design/integration.md) 12.8).

There is no attribution input. The replication protocol does not carry who ran
a transaction, and neither Quell nor the prototype's connector can supply it
([`design/integration.md`](design/integration.md) §12.5). Findings report the
actor as unknown rather than guess.

**A row count without a denominator is not a signal** — 400,000 rows is 92% of
one table and 0.4% of another. That is why the customer's declared ceiling is the
primary mechanism: it needs no size and no learning period, because the customer
supplied the number.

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

Three consequences, and they are the reason the envelope was the first thing to
freeze:

1. **Detection work needs no database.** The corpus and its gates run entirely
   on fixtures.
2. **Determinism is structural, not aspirational.** The same fixtures plus the
   same ruleset produce a byte-identical finding, because nothing downstream of
   stage 1 can read a clock or a network.
3. **The envelope is the contract everything else negotiates through.** Get it
   wrong and both the live path and the test path need reworking.

## Concurrency

```text
source A ──► [decode → ledger → … → finding]   single writer, commit order preserved
source B ──► [decode → ledger → … → finding]   independent, runs in parallel
```

**Single writer per source. Parallelism across sources, never within one.**

Commit order is what makes the record meaningful and replay deterministic.
Parallelizing inside a source destroys both, and cannot be retrofitted without a
rewrite. This is the one constraint in the design that is not negotiable later.

## Deployment shape

Two commands, and that is the topology, not a demo convenience:

```text
direct   quell-stream ──── ledger file ────────────────────────────► quell
bus      quell-stream ──── ledger ──► quell-publish ──► Redis ──► quell -bus
```

The design was specified as one process. It is two so that the
acknowledge-after-durable rule lives in one small program that does nothing
else — `quell-stream` cannot be made to judge, and `quell` cannot be made to
acknowledge. The file between them is the evidence, and it replays.

What makes the bus path cheap: transport is already an iterator of envelopes
behind `Source`, and the ledger is already behind an interface with a
conformance suite. What makes it optional: nothing inside Quell reads the bus;
only the platform does.

## The agent

`quell-agent` is the two commands above joined into one process for a customer
host, reporting to a server over the fixed contract in
[`api/agent/openapi.yaml`](../api/agent/openapi.yaml). It reads the
replication stream into a local ledger, cuts the ledger into windows on commit
time, judges each window where it stands, and pushes the judged window to the
server. Nothing here is a second detector: the rules, features and window
policy are the packages `quell` and the corpus gate use.

```text
PostgreSQL ──► stream ──► ledger (minimised) ──► windower ──► HTTPS ──► server
                 ▲                                   │
                 └──── acknowledge ≤ server floor ◄──┘  raised per accepted window
```

**The acknowledgement rule differs from `quell-stream`'s, and it is the reason
the agent exists as its own program.** `quell-stream` acknowledges once its own
ledger is durable, because that ledger is the record. The agent's ledger is a
working file on a customer host; the record is the server's. So the slot is
acknowledged only up to positions the server has accepted a window for: the
pipeline's acknowledgement is clamped to that floor, and the floor rises when
`POST /windows` answers `accepted: true`. On a quiet database the slot still
follows the server's keepalives, but only while nothing is in flight AND the
ledger holds nothing past the floor. The connection tells the server it is
alive every 10 s or less, whether or not anything is reading, so a backlog
that takes longer than `wal_sender_timeout` to drain is not cut off. Each of
those updates asks for a reply, so a caught-up stream on a quiet database
still hears the server (`docs/design/evidence.md`). After a restart, a window
carried over in the ledger closes on quiet time counted from when the new
stream caught up to the server's log (`Conn.CaughtUp`). It does not wait for
a transaction a quiet database may never send (`docs/design/agent.md`). A token the server refuses stops
reporting and never the stream: the ledger keeps filling, bounded by the
window budget, and the backlog is judged when the token works again.

**No transaction is held past a memory budget**, 30% of the Go memory limit.
Past it the decoder counts rows per relation instead of holding them, the
ledger stores the counts, the window is judged from them, and the window
carries a `quell.oversized_transaction` observation naming the task memory
that would have held it. A transaction too large to hold would otherwise kill
the agent on every redelivery while the slot retained write-ahead log. See
[`design/agent.md`](design/agent.md).

**What leaves the host:** a registration, heartbeats, size samples
(`reltuples` per relation), judged windows with per-relation counts and their
findings, coverage gaps and retention observations. No row content and no
keys: the ledger itself holds evidence minimised to hashed keys, and a window
carries counts and a verdict. Judged evidence is pruned from the ledger once
no finding under review can still need it, so the file is bounded by the
review period, not by the age of the deployment.

## State ownership

Every piece of mutable state has exactly one owner and one required property.
Ambiguous ownership is how a checkpoint ends up ahead of the evidence it claims
to describe.

| State | Owner | Required property |
|---|---|---|
| Source position | `quell-stream`, via the ledger | **Never ahead of accepted evidence** |
| Transaction evidence | The ledger | Append-only, idempotent, replayable |
| Table sizes | `-sizes` | An all-clear requires a denominator the caller vouches for; otherwise undecidable |
| Declared ceilings | `-limits` | The customer's; a table without one is undecidable, never silently fine |
| The window | The caller — the ledger between runs, or `-idle` on the bus path | Stated on the finding as its observed span. Its contract is open: [`NEXT.md`](NEXT.md) D-1 |
| Detection policy | The ruleset | Versioned, and the version is stamped on every finding |
| Findings | stdout, `-json`, `-signal` | Traceable to evidence and a ruleset version; identity hashes the detector, the evidence, and the deciding ceilings |

## What this sensor covers, and what it does not

Quell is one sensor. Stating its coverage boundary in the architecture prevents
the transaction stream from being presented as general database-ransomware
coverage, which it is not.

| Attack or failure path | Primary evidence source | Quell |
|---|---|---|
| Committed destructive DML — `DELETE`, `TRUNCATE`, in-place overwrite | **Quell** | **Direct coverage** — two detectors |
| Bulk copy into a table — exfiltration staging | **Quell** | **The copy landing** — Quell sees the write, not the read that filled it |
| Schema or permission change (`DROP TABLE`, partition drop, `GRANT`) | Database audit or catalog history | **None from the stream — measured: zero events.** Size sampling can notice the collapse and report a gap |
| Read-only theft (`SELECT`, `COPY TO`) | Audit, proxy, or network telemetry | **None** — the log carries writes |
| Service stopped, files encrypted externally | File and block inspection, service health | **None directly** — but supplies the last clean committed transaction before the source fell silent |
| Snapshot, backup, or cloud resource deletion | Cloud and backup control-plane audit | **None** |

Each row that Quell does not cover is a row where some other sensor already does.
The design intent is that these correlate into one recovery decision — by time,
scope and provenance — rather than that Quell grows to cover all of them. Quell
does not correlate its own three detectors either; the platform does.

## Where the risk actually is

Worth stating on the architecture page, because the diagram makes the pipeline
look like the hard part and it is not.

| Component | Difficulty | Why |
|---|---|---|
| decode | Medium | Protocol work, well-specified, testable against fixtures |
| ledger | Medium | Idempotency and acknowledgement ordering must be exactly right |
| features | **Low** | Arithmetic over evidence |
| **detectors / the customer's ceiling** | **High** | Separating an attack from a DBA doing their job is the entire product |
| finding | Low | Serialization |

Detecting a large deletion is roughly forty lines. **Not firing on the fifty
legitimate ones is the work.** `MVP-DESIGN.md` §3 and `design/features.md` §6.4
are the sections that matter most.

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

**And staleness is a property of the estimate, not of the read.** The same lag
that saves the denominator makes the silent-collapse check wrong in the window
*after* a large deletion: its before sample still counts the deleted rows. Each
sample therefore carries when PostgreSQL computed it, and removals the stream
carried after that moment are credited to the comparison
([`design/enrichment.md`](design/enrichment.md)).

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

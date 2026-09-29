# Quell MVP — requirements, against the Elastio SAD v3.0

One row per requirement in the SAD's §1.2 table. For each: what we think, what the
MVP builds, and what we would say to Greg. This file is the source for the comments
we leave on the SAD, so the wording here should be usable more or less as written.

**Scope**: PostgreSQL only, MySQL-ready. Capture and analysis tiers. Everything is
judged against one test — *does this help answer whether bulk deletion can be
separated from routine database work?* That is RISK-1 in the SAD and the decision
point in our own `MVP-DESIGN.md` §10.

**Standing rule** (see `CLAUDE.md`, "What we owe Elastio"): specify fully, implement
minimally. A design requirement is not cut because our MVP will not implement it.

**What counts as a gap.** Bounded work against a settled contract is not a gap — it
is typing, and we say *supported, not implemented*. Work that first requires a
decision **is** a gap, however small the code. Prefer "supported by the contract"
over a time estimate: a day for one SIEM destination is not a day for four, and an
estimate quoted back at us is a promise we did not mean to make.

| Status | Meaning |
|---|---|
| **decided** | Settled between Gary and Kai; ready to comment on the SAD |
| **open** | Not yet discussed |
| **ask Greg** | Needs the product owner |

---

## FR-1 — Consume committed changes from PostgreSQL and MySQL

**Status: decided — PostgreSQL only; MySQL-ready by structure, not by code.**

MySQL-readiness is already structural and needs no new work: `internal/evidence` is
engine-neutral by contract ("Nothing in this package may be PostgreSQL-specific"),
`Lineage` already abstracts PostgreSQL timeline id versus MySQL server uuid, and
`source.Source` is the single engine-specific seam. Adding MySQL is one
implementation behind that seam.

**We build**: the PostgreSQL path only — `internal/pgoutput` and
`internal/replication`, already done.

---

## FR-2 — Normalize both engines into one internal event

**Status: decided — satisfied. It is the requirement we meet best.**

FR-2 is about **engine-agnosticism**, not about event granularity — the rationale
says so: "every component downstream of ingestion is engine-agnostic, which bounds
the cost of adding an engine to one connector." (An earlier draft of this file
answered a granularity question instead; granularity belongs on §8.1, below.)

`internal/evidence` states the requirement as a package invariant: *"Nothing in this
package may be PostgreSQL-specific. Engine differences are confined to how a
Position and a Lineage are produced, never to their shape."* `Lineage` already
abstracts PostgreSQL timeline id versus MySQL server uuid, and `source.Source` is
the single engine seam.

**The one thing worth raising.** SAD 5.2 claims adding an engine means implementing two
adapters "and changing nothing else". The change-feed adapter genuinely normalizes.
The **session-feed adapter normalizes the shape but not the meaning**: PostgreSQL
joins on a transaction id that exists only while the transaction is open, MySQL on a
connection id that outlives it. Both emit `resolved / inferred / unresolved` — same
field, same type, very different distributions.

§8.3 then makes downstream behaviour *conditional* on that field: unresolved events
are "excluded from profile construction and from account-scoped detectors". So a
profile built on MySQL has rich account history and the identical code on PostgreSQL
builds almost nothing. **Engine-specific behaviour leaks past the seam FR-2 exists
to create** — through the statistics rather than the data, and it is a property of
the engines, not a normalization defect.

The instrument already exists (SAD 8.12 exports the attribution resolution rate). What
is missing is the sentence saying detection quality is a function of that rate and
the rate is engine-dependent by construction.

**We build**: nothing. The contract already holds.

---

## Note — event granularity belongs on §8.1, not FR-2

Both shapes work, and the real difference is **where transaction grouping happens**:
the SAD streams per-change events and lets analysis reassemble; we emit whole
committed transactions. Both need the same thing on the wire — every change carries
its transaction id and commit position, which §8.1 already has — so the contract is
identical and the choice sits behind it.

Per-change streaming is the better default because capture never buffers a
transaction of unbounded size, and the largest transaction on the wire is the one a
mass deletion produces. Worth stating which tier reassembles, since the
batch-versus-single-act signal depends on the grouping and nothing currently owns it.

**Correction to our own claim**: switching transport would not move our memory
ceiling, because the ceiling is not the transaction. `features.Compute` takes a
whole window and `deletedKeys`/`refilledKeys` hold every deleted key across it. Our
bound is O(rows in the window).

## FR-3 — Resolve the acting account, and record the confidence

**Status: decided — out of the MVP implementation, kept in the design.**

Actor is reported unknown. PostgreSQL attribution is a race by construction:
`backend_xid` exists only while the transaction is open, and the change is decoded
after it commits, so the join lands only if the poller sampled during that
transaction. Detection does not depend on it — the SAD's own ADR-008 says
destruction and encryption detection function fully without attribution.

**We build**: nothing. The actor field stays in the schema with its three states
(absent / observed-to-be-nothing / value) and is never populated. Identity fields
are listed in `MVP-DESIGN.md` §7 as brutal to retrofit, so the shape stays even
though the value does not.

**To Greg**: already commented on §8.3 — the two engines are not one mechanism with
two names, and the MySQL join is on `PROCESSLIST_ID`, not `THREAD_ID`.

---

## FR-4 — Independent detectors, each producing zero or more signals

**Status: decided — in, reduced to one capability.**

One capability: bulk deletion and truncation, with two discriminators — proportion
or declared limit, and transaction-size quantisation. `rules.Evaluate` composes
measurements rather than signals and emits one signal in the SAD's contract, which
is the pass-through case of FR-5.

**We build**: what exists, plus the two items in "What is left to build".

---

## FR-5 — Combine signals into a time-decayed composite, open an incident on threshold

**Status: decided — in the design in full; implemented as a pass-through.**

The model is sound, and better than its own diagram. Running the SAD's own numbers
(20-minute half-life, threshold 60):

| combination | composite | |
|---|---|---|
| Mass delete alone (CRITICAL 80) | 80.0 | crosses |
| Audit log alone (HIGH 50) | 50.0 | no |
| GRANT + backup drop | 42.4 | no |
| Backup drop + audit log, 13 min apart | 81.9 | crosses |
| GRANT + backup + audit, **no deletion at all** | **92.4** | **crosses** |

The last row is the point: **the chain crosses the threshold before any data is
destroyed.** The SAD's own figure undersells this by drawing "Incident opened" after
the mass delete.

**Ordered sequences need a chain detector, not a score.** A weighted sum is blind to
order: GRANT → backup → audit → delete and the exact reverse produce an identical
composite, and only one is an attack. `RansomwareChain` already does this. Composite
and chain are complementary — composite is the open-world safety net for
combinations nobody enumerated, chain is the closed-world encoding of a known
sequence.

**Boost rules are the redundant third mechanism.** A boost rule ("privilege
escalation followed by destructive DDL scores above the sum") is a chain expressed
as a multiplier. Three places for the same logic.

**We build**: signals, not findings-direct. Each carries `detector_id`, `severity`,
`confidence`, `correlation_key`, `commit_time`, `event_ref`, and since 2026-09-02
`window_closed_by` and, on a gap, `coverage`. No composite layer: with one detector
it was a pass-through, and with three detectors and a gap signal it is the
platform's — Quell correlates nothing. That avoided a retrofit that would have
touched the rules contract, the demo ingest and every corpus expectation.

**Our shape versus theirs.** `rules.Evaluate` composes *measurements* rather than
*signals*, and keeps something a weighted sum structurally cannot:

> `Applied` is false when the discriminator could not run at all. A check that could
> not run is not a check that passed.

A composite collapses "the check said no" and "the check could not run" into the
same number. Ours is right for one high-quality detector; theirs is right for a
product where many people add detectors over years. The seam is one signal.

**To Greg**: recommend dropping boost rules; note the 92.4 result; note that a
single CRITICAL crosses alone (already commented on SAD 8.5).

---

## FR-6 — Deduplicate within a per-category window, apply suppression rules

**Status: decided — in the design as written; two of its three jobs fall out of ours.**

- **Identity dedup: free.** `FindingID` is derived from evidence, explicitly so that
  "replaying the same window produces the same identifier". Redelivery and replay
  cannot produce a duplicate.
- **Volume dedup: structural.** `features.Compute` takes a *window* of envelopes, so
  one window yields one finding regardless of how many transactions it contains. The
  analysis window is the dedup window.
- **Cross-window merging: missing.** An attack spanning three windows gives three
  findings. Their 60-minute category window merges them into one incident. Real gap
  for a product; an analyst wants one incident, not a drip.
- **Suppression: by declared ceiling only.** The customer declares what each table
  may lose, have rewritten, or receive per window (`-limits`); a window inside
  those is recorded as below threshold with its reasoning kept, never dropped.
  Suppression-by-*override* ("mute this table for a week") does not exist.
  Operator convenience, not detection risk.

**We build**: nothing new. Deterministic IDs and window-scoped analysis already do
it. Cross-window merging and operator mutes are **documented limitations**, not
work — simple and stated beats complicated and half-right.

**To Greg**: FR-6 is supported. Identity dedup comes from the deterministic finding
id, volume dedup from window-scoped analysis. An attack spanning several windows
produces one finding per window rather than one merged incident; that is a stated
limitation of the reference implementation, not of the design.

---

## FR-7 — Deliver to SIEM and webhook destinations

**Status: decided — supported by the contract; not implemented.**

The finding is already stable JSON, so egress is one transport per destination and
touches no part of the design. Webhook and one SIEM destination are small; four
destinations with retry, backoff and dead-lettering are proportionally more. Say
*supported*, not *a day*.

**We build**: nothing. Findings to stdout/JSON and the demo API.

## FR-8 — Authenticated REST API

**Status: decided — supported by the contract; not implemented.**

The API is a thin projection of the data model, so it grows with the model rather
than independently. Most of the SAD's nine resource groups have no data behind them
in our MVP — no profiles, no suppression rules, no classification rules, no schema
history, no response actions — so serving what exists is small.

**We build**: the demo surface's three endpoints. Nothing more.

## FR-9 — Persist replication positions durably, resume after restart

**Status: decided — we keep our rule; his is sufficient for his MVP.**

This is the only requirement where we disagree rather than simply do less.

- **ADR-005** advances the position at a **commit boundary**.
- **`internal/pipeline`** advances only after the evidence is **fsynced to a durable
  ledger** — never on receipt, never on hand-off to a channel.

His is the weaker rule, and the gap is real: a position can advance once a commit is
*published*, and SAD 7.3 leaves the bus's own persistence "a deployment decision". Die
in that gap and the evidence is gone with PostgreSQL already told it may discard its
copy. That is the founding defect, and the whole design is arranged around it.

**Both positions can be right, because it depends what the record is for.** For a
**monitor** — tell me something bad happened — a bounded, reported gap is
acceptable: a missed window is a missed alert and you find out. For an **evidence
chain** — this is what you restore from and defend an audit with — a silent gap is
fatal, because a record with holes looks complete.

**Position**: we keep the strong rule. It already exists, costs nothing more, and is
what makes our claim true. We do not ask him to adopt it; we say plainly that it is
a stronger claim than his MVP needs, and we will keep it unless he proposes a design
that closes the gap another way.

**We build**: nothing new — `internal/ledger` and `internal/pipeline` already do it.

## FR-10 — Delegate encryption classification to Elastio ED

**Status: decided — integration supported; detector accuracy explicitly not claimed.**

Two different things, and they must not be merged:

- **The integration** — submit buffers, consume a verdict — is bounded work against a
  settled interface. Supported.
- **Whether ED's verdict is accurate at column-value sizes** is RISK-4 and belongs to
  Elastio. We hand over the buffers; what ED concludes is theirs to get right.

The only thing that stays ours is the **wording**: "we can call ED" is not
"encryption detection works", and we should not write the second.

**We build**: nothing on the detection side. The call is ED's own gRPC contract
against ED's published server image, as the data plane makes it
(`cmd/quell-ask-ed`, [`design/integration.md`](design/integration.md) 12.8).

## FR-11 — Response actions behind dry-run and guardrails

**Status: decided — guardrail framework supported; no real action, by choice.**

Writing to a log is not a response action, it is logging. But the idea underneath is
right: **implement the guardrail framework — dry-run, protected-account list, rate
limit — with a no-op action as the only registered type.** That proves the safety
machinery without touching a customer database, and a real action later is a plugin
against a proven frame.

**Responsibility stops at the event.** We emit findings; what a response engine does
with them is downstream and Elastio's. We are not carrying the risk of an automated
action against a customer database.

Worth stating once in the design, because it is the SAD's only "Should" and probably
for this reason: a defect here is actively destructive — terminating the wrong
session mid-incident is worse than missing the incident — so the guardrails belong
in the design as mandatory before any real action ships.

**We build**: nothing.

## FR-12 — Classify by data sensitivity, severity boost per label

**Status: decided — supported by the contract; not implemented.**

A map from relation to label and a multiplier on severity. Trivial once there is a
severity to multiply.

**Worth noting**: this and the customer-declared per-table limit are **the same
configuration surface** — "here are my tables and what I expect of them." Build one
and the other is nearly free, so they should be designed together rather than as two
unrelated features.

**We build**: nothing, but keep the config surface shaped so labels drop in.

---

## Requirements the SAD does not have, that the MVP claim needs

**Status: all four decided.** MR-1's unit was reopened on 2026-08-31 — a second
outside review observed that "a rate over a window" needs a window, and nothing
defined one — and settled on 2026-09-01. **The contract: a window is what one run
of `quell` judges.** On the direct path that is the whole input, so the operator's
cadence *is* the window; on the bus path it is everything until the stream has been
quiet for `-bus-idle`. Every finding carries `window_closed_by` naming which rule
bounded it. Splitting by commit-time gaps was measured and rejected
(`TestSplittingByCommitGapsChangesDetection`: two authored detections erased, one
false positive gained), so there is no third rule until one clears that bar.
D-1 and D-2 in [REVIEW-RESPONSE.md](reviews/REVIEW-RESPONSE.md).

**MR-1 — A denominator.** A rate baseline answers "more than usual"; it cannot answer
"how much of the table", and that is what separates a purge from destruction. The
stream carries no table sizes. Primary mechanism is a **customer-declared per-table
limit, expressed as a rate over a window, not per transaction** — per-transaction is
what an attacker steps under by splitting the delete. The unit is rows per window,
and the window is what one run judges (status above); the finding says which rule
closed it. Catalog-read proportion is a secondary signal where available, labelled
as an estimate with its age, and never used to *suppress* a finding. **Exists** —
`rules.Config.Limits`, one `-limits` file for all three detectors.

**MR-2 — The recovery point on every finding**, whether or not detection fired,
because the recovery side consumes it either way. **Exists** — `evidence.Envelope`
carries `Begin`, `Commit` and `CommitTime`.

**MR-3 — Slot retention monitoring.** A tool that can fill `pg_wal` takes down the
database it was hired to protect. Report what is held; never drop the slot.
**Exists** — `internal/retention`, measured from `restart_lsn`.

**MR-4 — Byte-identical replay.** Without it the false-positive measurement is not
reproducible, and that measurement *is* the MVP. **Exists** — `internal/replay`.

---

## What the monitor answer changes

Greg, 2026-08-30: *"They are investigating an alert."* Quell is a **monitor**.

**Nothing needs building differently.** What changes is the claim and the emphasis:

- **Gap prevention is not required; gap accounting is.** For a monitor, silence must
  mean *nothing happened*. If it can also mean *we were blind*, no operator can tell
  the two apart. Our durable-ledger rule stays because it is already built and it is
  what makes our silence trustworthy — but it is our choice, not a correction to the
  SAD.
- **The recovery point is context, not the headline.** It stays on every finding
  because `evidence.Envelope` already carries it, but it stops being the claim.
- **The record-without-a-finding half has no consumer.** An operator investigating an
  alert does not read records that produced no finding. It costs nothing to keep —
  `rules.Evaluate` produces it either way — so keep it, stop citing it as the
  differentiator.

---

## What is left to build

**Status, 2026-09-01.** All three gaps below are merged, and the six items two
rounds of outside review left open are closed ([NEXT.md](NEXT.md), each with its
test). The 2026-08-31 claim that the MVP was complete is withdrawn as premature
*at the time*; whether it is complete now is a judgement against the FR status,
and this page does not make it.

Two rounds of outside review found what the three gaps did not cover, and each is
now closed: the analysis window had no contract, so the declared limit had no fixed
meaning (D-1, D-2 — settled 2026-09-01, status above); the M2 exit gate in
[MVP-DESIGN.md](MVP-DESIGN.md) 10 was not met and stood unamended (D-6 — replaced by
its measurement, 2026-09-01); and a `DELETE -> INSERT -> DELETE` sequence suppressed
the finding it should have raised, which is fixed but was not caught by any of the
three. What remains open is in [NEXT.md](NEXT.md).
See [REVIEW-RESPONSE.md](reviews/REVIEW-RESPONSE.md) for the full list and what each costs.

| # | Gap | State |
|---|---|---|
| **G1** | Per-table declared limit | **merged** — #183 / PR #186. `Config.Limits`, `declared-limit` check, `Check.Raises`, `quell -limits <file>`. Demonstrated on `ben-08-purge-unbatched`: no limit gives `UNDECIDABLE`, a limit of 500 gives `FINDING [high]` naming relation, count and limit |
| **G2** | Signal in the SAD's contract | **merged** — #184 / PR #187. `internal/signal`, `quell -signal <file>`. Silence writes no file; undecidable is INFO; confidence derived; all three check states survive the translation |
| **G3** | Surface the coverage gap | **merged** — #185 / PR #188. `retentionLine` leads with coverage before cost: `wal_status=lost` and a vanished slot both print `COVERAGE GAP` and say silence is no longer evidence that nothing happened. Healthy slots stay a cost report |

G3 was the one the monitor answer made *more* important, not less: for a monitor,
silence has to mean nothing happened, and a slot that lost its WAL was the single
case where it did not.

**What the MVP now demonstrates**, on `testdata/corpus/ben-08-purge-unbatched.ndjson`
and a live PostgreSQL: ordinary work produces no finding; a deletion past a limit
the customer declared produces one naming the relation, the count and the limit,
on a table nobody sized; the finding translates into the platform's signal with
its discriminators intact; and a source that discarded log we had not read says so
rather than going quiet.

**What it does not demonstrate**, and should be said plainly to Greg: the
correlation half of his architecture. Three detectors, each standing alone,
validate the discrimination claim, which is RISK-1 and the right thing to
validate. They show nothing about how the scoring model behaves with nine
detectors, correlation across them, and real signal volume.

### The evidence-chain option stays open

Greg answered **monitor** ("They are investigating an alert"), and the MVP is built
to that answer. Gary's decision on 2026-08-30: keep the stronger evidence-chain
reading alive as an optional design rather than closing it.

The reason it costs nothing to keep is that the machinery it needs is already
built and already tested: `internal/pipeline` will not let a source acknowledge a
position whose evidence is not durably accepted, and `internal/ledger` makes that
acceptance durable. Nothing in the monitor answer required removing either.

So the difference between the two products is not code, it is a claim:

| | monitor | evidence chain |
|---|---|---|
| what a finding is for | investigating an alert | choosing a restore point, defending an audit |
| a bounded gap | acceptable, if reported | fatal, because a record with holes looks complete |
| what silence must mean | nothing happened, or a gap was reported | nothing happened |

Elastio's own architecture advances the position at a commit boundary, which is
the weaker rule. If Greg later wants the stronger claim, the conversation is about
that difference — not about building anything.

## Loose ends that are Gary's call, not work

- **`docs/Greg_design/` is untracked and deliberately uncommitted.** It holds Greg's
  two `.docx` files, both footered *ELASTIO INTERNAL — NOT FOR EXTERNAL
  DISTRIBUTION*, plus review notes and screenshots. `git add -A` sweeps them in;
  putting Elastio-internal documents into a repo is a decision, not a default.
- **`.DS_Store` is not in `.gitignore`** and two are untracked in the tree.
- **The FR-9 comment on the SAD now reads wrong.** It implies Greg is under-built.
  He is not — he answered the product question and his rule fits his product. The
  *contradiction* finding stands (SAD 6.1 / 6.3 / 8.11 genuinely disagree); the
  "acknowledge only after durable storage" recommendation should become "here is
  why the contradiction matters for a monitor". Gary is editing the SAD by hand.
- **The deck's memory claim** says "a very large transaction is held whole in
  memory"; the tight bound is "a whole window of transactions". Gary's call:
  leave it, on the grounds that the distinction is not one a reader can act on.

### Two gaps that closed without work

- **The per-relation-per-transaction counter is no longer needed.** Choosing the
  declared limit as *a rate over a window* rather than per transaction means
  `RelationDestruction.RowsDeleted` — per relation, across the window — is already
  the right number. The decision removed the work.
- **Retention is already wired**, not just a library: `cmd/quell-stream/main.go`
  imports it. Only the surfacing in G3 remains.

### Removed: `internal/declared` (2026-09-01)

It compared the largest transaction against a declared job's ceiling — suppression
**by description** ("this matches my nightly job"). The MVP uses a ceiling **by
table** ("this exceeds what I allow here"), a different mechanism, and `declared`
had no production importer. Deleted rather than left unwired; the history has it if
job matching is ever wanted.

## Questions for Greg

**1. Will the platform hold a liveness expectation per source?** A coverage
gap — the slot lost or gone — reaches the platform as a signal at every exit of
`quell-stream`. But a dead process, a rebooted host or a partition produce no
signal at all, and only the platform can see that *nothing arrived*. The
integration assumes Elastio expects each source to speak (a heartbeat, or "no
evidence and no signal for N minutes") and raises "Quell stopped reporting" on
its own; and that it groups repeated gap observations into one incident.
Decided with the outside reviewer on 2026-09-02, delegated rather than built —
[`design/integration.md`](design/integration.md) §12.2.1. **Needs Greg's yes.**

**0. Is Quell a monitor, or an evidence chain? — ANSWERED by Greg, 2026-08-30:
"They are investigating an alert."** Quell is a monitor.

**What that settles.** A bounded gap is acceptable, so FR-9's commit-boundary rule is
sufficient for his product. Our stronger rule is not a correction to his design; it
is us building more than a monitor needs, and we should stop presenting it as a
defect in the SAD.

**What it makes MORE important, not less.** "A bounded, reported gap is acceptable"
puts the whole weight on **reported**. For a monitor, silence has to mean *nothing
happened*. If silence can also mean *we were blind for a while*, the monitor is
unreliable in exactly the way that matters, and no operator can tell the two apart.

So the requirement is not gap *prevention*, it is gap *accounting* — and the
SAD 6.1 / 6.3 / 8.11 contradiction now matters more than before, because it decides
whether a gap is even detectable. Bus eviction is recorded and visible; a crash
between publishing and persisting is not, because the process that would record it is
the one that died. That is the one gap a monitor cannot afford to have, and it is
invisible under the weaker rule.

**Our own build**: keep the durable-ledger rule. It already exists, costs nothing
more, and is what makes our silence trustworthy. But present it as our choice, not as
his omission.


---

### Answered by Gary, 2026-08-30 — not going to Greg

**Declared per-table limits.** Keep what we have. If Greg wants a different mechanism
he can ask, and it is a rule, not a redesign.

**Standalone or on the platform bus.** Standalone — and this was never really open.
The SAD already says so: I-4 marks the event transport **"Internal"**, meaning Quell's
own channel between its capture and analysis tiers, and *dbwatch appears exactly once
in the whole document*, in Appendix D as a source reference. Kai misread I-4's Redis
as possibly being dbwatch's bus and framed a fork that does not exist. Our
`internal/bus/redis.go` consumer of `dbwatch:events` is an **extra capability we
built**, not the architecture — an option to offer, not a decision to take.

**What the recovery scan needs in a finding.** Skip. Do the simple thing first and
learn from what a real scan actually asks for.

---

### Minor, for whenever the SAD is next edited

The flow figure says "18 independent detectors per event"; SAD 5.4 says "Nine detectors
are in scope for the first release". The number 18 appears nowhere in the text. Cheap
to reconcile, and the sort of thing a technical reviewer notices.

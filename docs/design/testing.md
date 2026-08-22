# Test framework and corpus discipline

The fitness function, how the corpus is built and what it may assert, and what
comparing captured traffic against it can and cannot establish.

Sections keep their original numbers. See [`../MVP-DESIGN.md`](../MVP-DESIGN.md) for the spine.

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
| `refill_ratio` | **outside** — captured 3.4, corpus 0..0 | since #65 this measures IDENTITY, and no corpus scenario returns a row it deleted — see below |
| `modal_share` | within — 0.909 vs 0.111..1 (21 scenarios) | — |
| `prefix_extent` | within — 0.294 vs 0.002..0.92 (6 scenarios) | — |
| `key_density` | within — 1 vs 0.115..1 (6 scenarios) | — |
| `proportion` | not computable | no destroyed relation had a known size; a capture carries no catalog |
| `destructive_share` | **vacuous** | the corpus spans the whole 0..1 domain |

**The corpus now exercises SQL NULL, and until recently it did not.**

67,276 columns across every scenario in `key`, `old` and `new`, and not one of
them null. Every null in the files was an `actor` field. So the three-state
contract — absent, nil, value — which is the stated reason a binary decoder
beats a text one, was asserted in the evidence model, in the bus wire format and
in two design documents, and exercised nowhere.

That was not abstract. Mutating the bus encoder to collapse nil into absent was
caught **only** by a constructed case; the full 1,561-transaction byte-for-byte
corpus round-trip passed the mutant.

The cause was one signature: `Tx.Insert` took `map[string]string` and could not
express a null even if a scenario had wanted one. `InsertNullable` and
`UpdateToNull` can, and two scenarios now use them — a migration backfill that
clears a column it could not determine, and a ransom note with no contact
address. 401 nulls across the two halves of the corpus, and the same mutation
now fails three tests including the corpus round-trip.

A key column is never null, deliberately: a null key identifies nothing, and
`internal/pgoutput` refuses to emit one, so a fixture containing one would
describe a stream the live path cannot produce.

**`refill_ratio` is now 0 across the entire corpus, and that is a finding rather
than a formatting change.**

Until #65 it counted rows: inserts-after-first-deletion divided by deletions. It
now counts identities — which rows left, and which of those came back — because
the row form was defeated by ordinary traffic. On `mix-02-gradual-onset`, 383
rows were deleted from keys 1–3342 while 357 rows arrived at keys 500000–500478,
and a 95.8% destruction was suppressed as a reload with **not one deleted key
returned**.

The consequence is that the discriminator now fires on nothing the corpus
contains:

| scenario | deleted | of those, returned | ratio |
|---|---|---|---|
| `ben-11-etl-reload-same-transaction` | 0 (truncate) | — | handled by `refill_after_truncate` |
| `ben-12-etl-reload-later-transaction` | 0 (truncate) | — | handled by `refill_after_truncate` |
| `ben-14-test-data-reseed` | 912 | 0 | it inserts new keys and deletes them on a LATER cycle, which is insert-then-delete rather than delete-then-refill |
| everything else | — | 0 | — |

So the discriminator can currently only *fail* to suppress. It suppresses nothing,
which means its value is untested rather than demonstrated: the corpus has the
negative case (`mix-02`, disjoint keys, must produce a finding) and no positive
one (a reload that puts the same rows back, which must be suppressed). That gap
is filed, and until it is closed nobody should claim this discriminator earns its
slot.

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
real traffic that is actually a claim about our parser.

The example this section carried has been fixed at the source, and the fix is
worth recording because the rule survives it.

The capture instrument used to take the column named `id` as the key, so
identical traffic differing only in the key column's name scored differently —
deletions covering keys 1–3 of an observed range 1–5:

| | key named `id` | key named `event_id` |
|---|---|---|
| `prefix_extent` | 0.6 | 0 |
| `extent_observed` | true | **false** |

The key is now **inferred from the relation's own DELETE lines**. Under replica
identity DEFAULT a delete carries the primary key and nothing else, so the column
set on a delete line *is* the key. Re-measured after the fix, `id`, `event_id`
and `session_uuid` all give `prefix_extent` 0.6 with the extent observed; the
column's name no longer matters.

**The rule is unchanged and still needed**, because the case that remains is
real: a relation that was never deleted from has no observable key at all. Its
extent is unmeasurable rather than zero, and scoring it would publish a claim
about our parser as though it were a claim about the traffic.

#### One place the name guess survives, deliberately

A relation that is only ever **updated** — a migration backfill is the obvious
case — has no DELETE to learn its key from, and the evidence contract *requires*
a key for UPDATE: *"without replica identity the changed row cannot be named"*.
Inferring nothing there means rejecting the transaction outright.

So for UPDATE, and only for UPDATE, the instrument falls back to the column named
`id` when nothing else is observable. That is the guess this section is otherwise
about removing, and it is kept because the alternative is worse: **an update
discarded is evidence lost, where a guessed key is evidence with one field that
might be wrong.**

It was found the hard way. Replacing the guess broke the capture route
completely — measured, 120 transactions per capture silently dropped — and
`scripts/workload.sh` reported a healthy-looking count throughout, because it
read the transaction total and discarded the rejection count beside it. That
script now fails on any rejection, and its parse is anchored to the summary line:
the old pattern also matched the rejection lines, so it broke precisely when the
number mattered.

An INSERT with no observable key is still left absent. Inserts are not required
to carry one, so nothing is lost by admitting we do not know.

*(An earlier version of this paragraph said the second case "yields `prefix_extent`
1 instead of 0.6". That was true when written and stopped being true six hours
later: #72 added a per-relation guard — `if d.RowsDeleted > 0 && d.KeysNumeric &&
d.ExtentObserved` — so an unrecoverable key now withholds the value instead of
publishing a confident wrong one. The commit that added the guard edited 289 lines
of this document's parent and did not touch this sentence. Worse, the paragraph
then contradicted itself two sentences apart: the line above already says
`prefix_extent` is zero when no key was recoverable. Nothing caught it — the
section checker validates that references resolve, not that prose agrees with
itself.)*

The argument this measurement supports survives intact, and is stronger than when
it was written: the harm described — a confident value sitting beside an honest
false flag — no longer happens, because the flag now gates the value.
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

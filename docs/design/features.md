# Features: where the discrimination lives

The measures computed from committed transactions, what the corpus measured
about them, the recovery boundary, and the published evidence on learned
baselines.

This is the longest of the stage documents because it carries both the design
and the measurements that justify it — a figure about a feature belongs beside
the feature. Sections keep their original numbers. See [`../MVP-DESIGN.md`](../MVP-DESIGN.md) for the spine.

---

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

Batch quantisation was written as the discriminator most of the corpus rests on.
**It rests on nothing: `internal/rules` records it and does not apply it**, and has
not since #47 measured it describing whichever traffic dominates a window rather
than the job. The check reports itself as `not applied` in every finding, with the
reason, so the claim was already contradicted by the product's own output.

What the corpus actually rests on, measured by ablation:

| discriminator | applied? | removing it changes |
|---|---|---|
| proportion | yes | everything — it is the detector |
| delete-then-refill | yes | **no verdict**: `ben-11`/`ben-12` go from `suppressed` to `undecidable`, which is a worse ANSWER but not a different one. Grading is 8/11/1 either way (6/11/1 when this was measured, before mal-12 and mal-13 were added) |
| batch quantisation | **no** | nothing; it is recorded only |

So detection today is proportion plus enrichment's gap check, and the two
discriminators shipped beside them contribute explanation rather than decision.
That is worth knowing before anybody adds a third.

The shape quantisation reads was still worth measuring, and this is what
PostgreSQL emits (`scripts/probe-batching-shape.sql`):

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
for both a purge and a full deletion. This was found by generating the corpus and
measuring it, before any discriminator existed to be wrong.

**A claim that stood here was false, and the corpus points the other way.** It
said density "runs 0.115 to 1 with benign and malicious on both sides of every
value, so the conclusion survives the correction." Recomputed over the six
scenarios that compute a key shape today:

| | scenarios | density | prefix extent |
|---|---|---|---|
| benign | ben-06, ben-14, ben-19 | 1.000, 1.000, 1.000 | 0.283, 0.800, 0.236 |
| malicious | mix-02, mal-03, mix-01 | 0.115, 0.570, 0.707 | 0.007, 0.920, 0.002 |

There is no value with benign on both sides: on this corpus **density separates
the two halves completely and prefix extent interleaves them**. The property the
paragraph attributed to density belongs to the feature it prefers instead.

**This does not make density the better discriminator, and nothing here should be
read as recommending it.** n is six, three a side; `ben-19`'s value comes from a
half-covered window; and the two examples the original argument rested on are no
longer both computable, which §6.4.3 already records. What it does mean is that
the *published justification* for preferring extent was not the measurement it
claimed to be, and a reader acting on it was acting on a sentence rather than a
number. Choosing between them needs a corpus that computes a shape for more than
six scenarios.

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

#### A relation with no key is not a relation with a composite one

`REPLICA IDENTITY FULL` is the standard advice for a table with **no primary
key**, and PostgreSQL then flags *every* column as identity. A decoder that
counts key columns concludes "composite key" — for a relation that has no key at
all. Reproduced live before it was fixed (#106):

```json
{"operation":"DELETE","schema":"vfy","table":"full_id",
 "key":{"kind":"k1","payload":"p1"}, "old":{"kind":"k1","payload":"p1"}}
```

There are now four key-shape states, not three: numeric, composite,
single-column-but-unordered, and **unkeyed**. A composite key is a deliberate
choice of several columns; a whole-row identity is the absence of any choice,
and they license different conclusions.

It is read from **the protocol's replica-identity byte**, never from the column
count, because a table whose primary key genuinely covers every column looks
identical from the outside and is a different fact.

No fixture in the repository could have caught this. The authored corpus holds
35,603 single-column keys and 736 two-column keys, all named `id` or
`tenant_id`, and **no FULL-identity relation at all** — the same shape as #98,
one level down: the corpus cannot exhibit a case it does not contain.

A null column under FULL is **part of the row, not a missing key**, and refusing
it was a second defect found while fixing the first. Measured: a DELETE on a
FULL relation with one null column produced an empty key, `Validate` rejected it
as *"a deletion that cannot name its row"*, and `internal/pipeline` returns that
as a terminal error — **one null on a keyless table stopped monitoring**, on a
row that `WHERE kind = 'k1' AND payload IS NULL` names perfectly well. FULL is
the advice for tables with no primary key, and a table keyed on nothing is
exactly where nullable columns live.

Under DEFAULT or an index the original reasoning still holds and a null key is
still refused: a primary key and a replica-identity index are both NOT NULL, so
a null there means something is wrong.

**The other half of #106 is a product decision and is still open.** With FULL,
the durable ledger now records *every column of every deleted row*, on precisely
the tables where FULL is the standard advice. That is customer data at rest, in
volume, and it is not what "we store evidence of what was destroyed" implies to
a reader. It needs an explicit answer rather than a default.

#### Churn: what left had only just arrived

Refill asks whether what left came back. **Churn asks whether what left had only
just arrived**, and they are opposite claims about the same rows.

A job that inserts data and then deletes it — a test-data reseed cycling, a
staging table being rebuilt — answers the second and not the first. No bar on
refill can recognise one, because nothing it deleted ever returns. Measured,
walking each window in order:

| scenario | deleted | of those, created by this same window |
|---|---|---|
| `ben-14-test-data-reseed` | 912 | **684 — 75%** |
| `mix-02-gradual-onset` | 383 | **0** |

**It subtracts rather than suppresses**, and that is the whole design. A veto is
all-or-nothing and needs a threshold to fire; subtraction needs neither and
keeps the part that *is* destruction visible. A window that deletes 600 rows of
which it inserted 500 is judged on 100, and a window that deletes 1,000 of which
it inserted 50 is still judged on 950 — a wipe cannot hide behind a little churn
beside it.

Order is the entire content of the measure. Insert-then-delete is a job tidying
up after itself; delete-then-insert is a reload. Counting rows read both as the
same thing, which is exactly how #65 was defeated.

**It does not rescue `ben-14`, and the reason is worth stating.** That scenario
runs four reseed cycles, and the *first* deletes the original seed — rows that
genuinely pre-existed the window. 25% of its deletions are stored data, and
against its declared table size that is the whole table. So churn correctly
reports 75% and correctly declines to excuse the rest.

What `ben-14` would need is a different measure again: **the table was
repopulated**, which is a claim about size recovered rather than about
identities. `refill_after_truncate` is that claim for the truncate path and
there is no equivalent for delete-then-reload-with-new-rows. Filed as #131.

#### A counted transaction: counts, and no claims past them

A transaction the agent was too large to hold arrives as counts per relation
(`evidence.CountsOnly`, [`agent.md`](agent.md)). `Compute` adds its counts where
counts go -- operation totals, rows deleted and inserted per relation,
truncates, the transaction behind each insert -- and every feature that needs
a row's identity withholds its claim, in the direction that cannot hide
destruction: the relation is always unrefilled (so refill ratio is zero and a
truncate in it is never refilled), churn is zero, key shape is unknown, and
its updates are unidentified, so rows rewritten is a floor. Order inside the
transaction is unknown, so its own inserts are taken to precede its truncate.
`CountsOnlyRelations` names the relations, and is empty, and absent from the
JSON, for every window without such a transaction.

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
compared a run against what they told us, and the measurement said it worked:

> **Removed 2026-09-01.** The package had no production importer — the MVP's
> suppression is the per-table ceiling (`rules.Config.Limits`), not job matching.
> The measurement below stands as a record; the code is in the history.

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
the boundary is the product. `internal/boundary` measured how far an estimator
missed it, and both estimators it held failed the harness (below).

> **Removed 2026-09-01.** Neither estimator shipped and nothing imported the
> package. The measurement stands as a record; the code is in the history.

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
*(An earlier version of this paragraph continued: "Three further families —
baseline-max-exceeded, CUSUM, and first-purely-destructive — also reach error
exactly 0; 15 of 20 parameterisations measured do." **None of those three families
exists in this repository.** `internal/boundary/estimators.go` contained exactly
two (until the package was removed on 2026-09-01) — `FirstDestructive` and `FirstThresholdCrossing` — and a tree-wide grep for
`CUSUM` finds only that sentence. The measurement was real when taken, and the
instrument that produced it was then thrown away, leaving a figure nobody can
reproduce and three names that resolve to nothing. It is removed rather than
restated: publishing a number whose instrument is gone is worse than publishing
none, and `README.md` cited this one as the reason M2's third clause "looked
harder than it is".)* Quoting one parameter's miss as the family's ceiling understated what
this estimator shape can do, and it is the reason M2's third clause looked harder
than it is.

**It is nonetheless unpassable, for a structural reason rather than a tuning one.**
The gate also requires zero spurious nominations on benign scenarios. Zero
spurious needs a threshold of at least 2000, because `ben-08-purge-unbatched`
commits 2000 deletes in one transaction; nominating at all requires at most 539 on
`mix-01` and 41 on `mix-02`. **The zero-spurious region and the nominating region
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
allowed to reach the harness, `first-destructive` nominated a boundary on **eleven
of thirteen** of them — which is the same fact from the other side: if any deletion is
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

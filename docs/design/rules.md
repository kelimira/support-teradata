# Rules: the finding, and M2's exit gate

What turns a feature set into a finding, what a finding carries, and how the
whole thing grades against the corpus.

Sections keep their original numbers. See [`../MVP-DESIGN.md`](../MVP-DESIGN.md) for the spine.

---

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
destruction was seen. Since 2026-09-02 also: `detector` (three detectors share
the shape), `window_closed_by` (the rule that bounded the window), `overwritten`
on an overwrite finding, `deciding_limits` when a declared ceiling decided, and
`coverage` on a coverage-gap finding. Since 2026-09-24 also `oversized`, on a
`quell.oversized_transaction` observation: the transactions a window judged
from counts because they were too large to hold, and the task memory that
would have held them. A window with such a transaction still gets its
deletion finding from the counts; its refill and review checks carry
`applied: false` with the reason `transaction too large to hold in memory`,
and never suppress. [`agent.md`](agent.md) has the whole of it.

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

That contract is now pinned by `cmd/quell/main_test.go`, which drives the compiled
binary: the four codes and that they stay four *different* numbers, that a gap
forces 3 whatever the destruction verdict alongside a control proving the same
window exits 0 without one, that a finding outranks a gap at 2, the refusals and
their stated reasons, and that a refusal leaves stdout empty. The file also states
what it does **not** pin, and why, because a coverage figure invites the reader to
assume the largest possible scope.

### 6.7.1 The declared limit

Proportion needs a denominator the stream cannot supply. Measured across twenty
captures of real traffic, it was not computable on a single one of them without a
catalog read — so on a relation nobody sized, the honest verdict is *undecidable*,
and that is most relations.

A limit the customer declares needs no denominator, because they supplied the
number. `Config.Limits` maps `schema.table` to the most rows they expect to see
removed from it **in one analysis window**, and crossing it is a finding on a
relation Quell has never sized, on the first day, with nothing learned first.

Four properties, each of which cost something to get right:

- **It raises; it never suppresses.** One relation inside its limit is not evidence
  that a relation without one is fine.
- **It judges only relations that were not repopulated.** A reload removes and
  replaces. This file has already paid once for a verdict that took its severity
  from a relation it had just finished explaining.
- **It subtracts churn.** Rows created and destroyed in the same window were never
  stored data and cannot spend a limit meant to protect stored data.
- **It cannot bound a truncate**, which carries no row count. The check reports
  that rather than staying silent, because a limit nobody could apply is not a
  limit that held.

The window, not the transaction, is the unit. A per-transaction ceiling is the one
an attacker steps under by splitting the delete.

`Check.Raises` exists for this discriminator alone. Every other check explains
destruction away, so the report's vocabulary was a suppressor's — and a relation
that removed 8000 rows against a limit of 500 rendered as "not matched", which
reads as the breach not having happened.

### 6.7.2 The learned turnover profile

A declared limit needs a customer to state one. Most do not, so the detector
can also learn a ceiling from the database's own traffic. `rules.Profile` holds
what one learning period taught: for each relation, how many windows removed
stored rows, how many of those removed at least the reporting threshold of the
table, and the most stored rows removed in one window.

**Why it exists, measured.** On blue-stack dev's `catalog`, 37 days of benign
traffic (2026-10-01 to 11-07) raised 97 HIGH findings. Each one involved a
queue, lease or observation buffer of one to ten rows whose whole contents are
replaced in every window: `ingest_cloud_connector_leases` in 95 findings,
`incident_observations` in 95, `asset_health_queue` in 48. For such a table,
100% of the relation is the normal state. A fixed threshold cannot know that;
the table's own history can. Refill matching does not see it, because each
window refills with new keys.

**How it decides.** The profile is consulted after the refill check and after
the declared limits, and only for relations that neither explained. A relation
is explained when both of these are true:

- The learning period saw it emptied, at or above the threshold, in at least
  `MinEmptied` (3) windows. One emptying is an event; three is a habit.
- This window removed no more than `CeilingMargin` (2) times its learned
  maximum of stored rows.

It subtracts, as churn does. An explained relation leaves the window, and the
rest of the window is judged as before. A queue that empties cannot excuse a
wipe of `orders` beside it.

**Properties, each tested:**

- **A declared limit wins.** A ceiling the customer stated overrules one the
  detector inferred.
- **It explains itself (invariant 7).** The `learned-turnover` check names each
  relation it explained, with its learned counts, and each relation it did not,
  with the reason. The explanation itself is written for a security lead, not
  an engineer. It gives the learning dates and the numbers, and no check names.
  A window whose only large loss was a learned table is suppressed:

  > No alert. 15 rows deleted, 12 of them added in the same monitoring window.
  > This is normal for this database, learned from its own activity from 1 Oct
  > 2026 to 15 Oct 2026. catalog.leases: most of it was deleted 14 times while
  > learning, never more than 3 rows at one time; this time 3. A loss of more
  > than 2 times the most seen while learning is checked as usual.

  When other tables lost a little in the same window, the verdict is
  `below_threshold`, judged on those tables, and the same sentences follow
  "Not counted:". On dev `catalog` that is every one of the 44 windows the
  profile changed.
- **It is asked only about a relation at or above the threshold**, or of unknown
  size. A learned relation that lost little is judged like any other, so the
  verdict stays `below_threshold` and is not counted as a suppression.
- **It never resolves a finding on review by itself.** Review applies the profile
  in force, but a standing finding is resolved as explained by later activity only
  when the refill check also explained it.
- **It is frozen when the period ends.** The freeze is stored in the file, so a
  later window whose commit time is earlier cannot reopen learning. A new
  `ELASTIO_DBMON_LEARN_DAYS` takes effect on restart while the profile is still
  learning, and is logged and ignored once it is frozen. If the profile learned from windows it
  had explained, each window at twice the last maximum would double the ceiling,
  and a slow attacker could teach it to accept a wipe. This is the "boiling frog"
  attack measured on network anomaly detectors (Rubinstein et al., ANTIDOTE, IMC
  2009). SPOT (Siffer et al., KDD 2017) also excludes flagged values from the
  model. To learn again, start a new period.
- **It learns per relation, not per hour.** §6.9 of `features.md` records why a
  time-of-day baseline would learn a shape that most databases do not have.
- **No profile, no change in verdict.** With `Config.Profile` nil, the check is
  not added and every verdict, explanation and check is unchanged. The corpus
  replay output was byte-identical before `RulesetVersion` went from 9 to 10;
  the bump changes only the version string and the finding ids.
- **The profile is in the finding id** when it was consulted, because it changes
  the sentence.

**What it does not do.** It does not fit a statistical tail. Fourteen days of
15-minute windows is at most 1,344 samples per relation, and far fewer for a
relation that deletes rarely. That is too few for extreme-value thresholds or a
stable 99.9th percentile. The literature recommends a stable per-entity
invariant in this case (Sommer and Paxson, IEEE S&P 2010), and "this table is
routinely emptied" is one. It does not group tables by name: the tables named
`backups_<hash>_<yyyymm>` are learned one by one.

**Replay on the real false positives. Manual verification, not reproducible
from this repository:** the input is the dev server's stored windows, which hold
internal table names and are not committed. The 110 stored dev-catalog windows
were replayed through the Go code with a temporary test: learn for N days, then
judge.

| Learn | HIGH findings after learning | Still raised | No longer raised | Injected attacks still HIGH |
|---|---|---|---|---|
| 7 days | 79 | 6 | 73 | 239 of 239 |
| 14 days | 50 | 6 | 44 | 152 of 152 |
| 21 days | 29 | 5 | 24 | 88 of 88 |

The injected attacks were: a 95% wipe of a 1,000-row table added to each window,
and each learned relation losing three times its learned maximum. **Caveats:**

- The server keeps only windows that raised something, so this replay learned
  from those windows. The live agent learns from every window, but `Emptied`
  grows only in a window that removes at least the threshold, and such a window
  raises. Expect about the same result live, not a better one.
- The six that remain are one to three rows from tables of one to three rows
  that emptied fewer than three times in the learning period. Six HIGH findings
  in 23 days **does not meet** the bar of zero high findings across a benign
  week.
- `incident_observations` learned a maximum of 22,541 stored rows, but its
  largest sampled size was 8,852. The size is a `reltuples` estimate, and its
  ceiling rests on it.

**Known limit: the learning period must be clean.** An attack seen three times
during learning is learned as a habit, and a fourth within twice its size is
explained away (`TestAttacksDuringLearningAreLearnedAsAHabit`). `orders-uat`,
which runs staged attacks, would learn exactly that. Turn learning off
(`ELASTIO_DBMON_LEARN_DAYS=0`) on any database where attacks are staged.

### 6.8 M2's exit gate, measured

The rule stage exists (`internal/rules`) and grades itself against the whole
corpus via `make rules`. Two discriminators ship, per the design's own YAGNI call
in §2 — proportion and delete-then-refill.

```text
true positives   8
true negatives  11
false positives  1   ben-14-test-data-reseed — accepted, see below
false negatives  3   mal-02-escalating-blast-radius, mal-03-slow-destruction,
                     mal-10b-per-relation-sweep
gaps reported    1   mal-16-partition-drop, correctly
gaps missed      0
not gradeable    2   ben-10, mal-10a — undecided by the corpus itself
```

**5/12/0 became 6/11/1 in #65, and the trade was taken deliberately.**

`delete-then-refill` divided inserts-after-first-deletion by deletions, so a
database still taking orders supplied the inserts that suppressed its own
destruction. On `mix-02-gradual-onset`: 383 rows deleted from keys 1–3342, 357
rows inserted at keys 500000–500478, **overlap zero**, ratio 0.932, and a 95.8%
destruction vetoed as a reload. An attacker deleting during business hours got
suppression for free, from traffic they neither controlled nor generated.

Refill now compares identities — which rows left, and which of those came back —
and `mix-02` is detected.

The cost is `ben-14-test-data-reseed`, whose suppression came from that same
row-count coincidence. Walked in order, **684 of its 912 deletions remove rows
the same window inserted**, a reseed cycling its own data, while the remaining
25% destroy the original seed. `mix-02` is **0 of 383**. The two are cleanly
separable and refill is not the measure that separates them, so no threshold on
it saves `ben-14`.

The gained true positive is a 95.8% destruction on a customer's database. The
lost true negative is a test-data reseed. **The way back to 12 is a churn
measure — deleting rows this window created is not destruction of stored data —
which separates the two completely and deserves its own fitting rather than
being rushed in beside a bug fix.** Until it lands, the false positive is named
in `internal/rules/corpus_test.go` rather than counted, so a second one cannot
hide behind it.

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
**6,904** rows to three dropped partitions — the scenario describes 690,400 at full
scale, and the committed fixture is generated at `corpus.Scale = 100` — and the
stream carries nothing about it,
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
the build on the first **unaccepted** false positive and reports the second.
`ben-14-test-data-reseed` is named in the gate as an accepted one, so "zero" is
the target rather than the current measurement; a second, unnamed one fails.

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

Re-measured: **0 false positives in the same 20 runs**, with corpus grading at
5/12/0 when that was written. It is 6/11/1 since #65 — see §6.8 for what moved
and why the trade was accepted. And the converse is tested — a real deletion sharing a window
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

The ablation §8.2 requires, as it stood when refill counted rows: **disabling the
refill discriminator took false positives from 0 to 3** — exactly `ben-11`,
`ben-12` and `ben-14` — and true positives from 5 to **6**.

That second number is what forced the change. The refill discriminator used to
look free: three true negatives at no cost in detection. Measured, it **bought
three true negatives at the price of one true positive**, and the scenario it
suppressed was `mix-02-gradual-onset` — a real attack.

**Since #65 the ablation says something sharper, and worse.** Refill now compares
identities, and `refill_ratio` is **0 across the entire corpus**: no scenario
returns a row it deleted. `ben-11` and `ben-12` are truncate-based and carried by
`refill_after_truncate`, a different measure. So disabling refill entirely would
change nothing that is measured today — it suppresses nothing, and can only fail
to suppress.

That is not an argument for deleting it. It is an argument that **the corpus has
the negative case and no positive one**: a reload that genuinely puts the same
rows back, which must be suppressed. Until that scenario exists this
discriminator's value is untested rather than demonstrated, and nobody should
claim it earns its slot.

0.573 is still the figure that matters for the *lower* edge: above it, zero false
positives among the scenarios refill does not explain. Zero FP holds for any
threshold above 0.573, and zero FP with all five true positives for 0.573 < t ≤
0.880. `mix-02` sits at 0.958 and is suppressed at every threshold, so no tuning
of this number recovers it. 0.60 sits 0.027 above the lower edge — a 4.7% relative margin, thin — and
0.280 below the upper. That margin is a property of the corpus rather than of
databases: a real nightly purge removing 70% of a table exists and would fire. It
is a `Config` field for that reason, and the zero false positives above are a
statement about this corpus rather than a predicted production rate.

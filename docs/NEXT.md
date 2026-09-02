# What is next

The MVP is accepted. It works: it captures every committed transaction, it
cannot lose one, and it raises the three attacks the demo shows. What remains
is the distance between *working* and *trustworthy* — six places where Quell
could be quietly wrong and nobody, including Quell, would know. None of them
is a bug. Each is a decision that was never written down, or a claim that was
never checked.

Each one below is stated as the **smallest change that closes it** — small
enough for anyone with the repository to build, with the test that proves it
named — and, in plain language, **why it has to be now** and **what is
missing if it is skipped**. Sizes are honest estimates for someone who has not
read the code before.

Recommended order: D-6, D-7, D-3, D-1 with D-2, the corpus gate, D-5. About
three working days in total, and every step ships on its own.

**All six closed on 2026-09-01**, each with the test named below; the status
line under each heading says what landed.

The labels are the ones the outside reviews used
([`reviews/REVIEW-RESPONSE.md`](reviews/REVIEW-RESPONSE.md)).

## In one screen

| | What is at stake, in one sentence | If we skip it | Size |
|---|---|---|---|
| D-6 | Our own design document says we cleared a bar we did not | The first reader who checks one number stops believing all of them | 1 h |
| D-7 | A finding can name the wrong database and nothing would notice | An alert that points at the wrong system, with no way to tell | 2 h |
| D-3 | The customer's own limit is sometimes overruled, silently | "Why didn't it fire?" has no answer in the record | ½ day |
| D-1/2 | "Rows per window" has no definition of *window* | Every limit a customer sets means nothing fixed, and changing the definition later breaks them all | ½ day |
| corpus | The detection the demo leads with is the one our regression suite never runs | A change can break the headline demo and pass every test | 2 h |
| D-5 | When Quell goes blind, the board looks exactly like a quiet day | A monitor whose off-switch is invisible — the one failure a monitor cannot have | 1 day |

---

## D-6 — The M2 gate is neither met nor replaced · 1 hour

**Done 2026-09-01 (#209).**

**The gap.** [`MVP-DESIGN.md`](MVP-DESIGN.md) §10 sets an exit criterion for
milestone M2 that the corpus does not meet, and no one has written down what
replaces it. A design document that carries a bar the product did not clear —
without saying so — is the failure mode that has recurred most in this project.

**Why now.** This document is what Elastio's engineers will read first, and it
currently contains a claim that is false. It costs an hour to make true.

**If we skip it.** The first person who checks one number against the tests
finds it wrong, and from then on doubts every other number in every document —
including the ones that are right. Credibility is lost per document, not per
sentence.

**The smallest change.** Replace the criterion with the measurement. In
`MVP-DESIGN.md` §10: the true-positive count and the benign mix *as the tests
pin them* — `measuredTruePositives` and `TestTheBenignSignalMixIsKnown` in
`internal/rules/corpus_test.go` — with the scenarios missed and the one benign
HIGH named, and the date the numbers were accepted. Copy the numbers from the
test constants, never from memory: the tests are the ratchet, and the document
should point at them rather than restate them.

**What it unblocks.** Every later true positive raises the ratchet, and the
document stays correct because it cites the constant rather than the value.

**Test.** Already exists: the ratchet tests fail if the numbers move down.

---

## D-7 — `-source` is asserted, never checked · 2 hours

**Done 2026-09-01 (#210).** The source is derived from the evidence; `-source` asserts it; two sources in one input are refused.

**The gap.** `quell -source <id>` is a string the operator types, and it becomes
part of every finding's identity. Nothing checks it against the evidence, so a
ledger that mixes two databases is judged as one, under whichever name was
passed.

**Why now.** Every finding says which database it is about, and today that is
whatever someone typed. Once the platform correlates findings across databases,
a name that was never checked is a name that can be wrong — and the platform
will trust it.

**If we skip it.** An operator can be sent to investigate the wrong database.
Worse, evidence from two databases can be judged together as if it were one,
and the finding will look perfectly normal. Nothing in the record would show
either happened.

**The smallest change.** Derive the source from the envelopes and turn the
flag into an assertion: in `cmd/quell`'s read loop, refuse (exit 1, naming both
ids) if any envelope's `source_id` differs from the first — or from `-source`,
when given.

**Test.** In `cmd/quell/main_test.go`: two envelopes with different `source_id`
→ exit 1 and both ids in stderr; one id with a matching `-source` → unchanged.

---

## D-3 — The refill pattern silently outranks the customer's ceiling · half a day

**Done 2026-09-01.** The `declared-limit` check now reads *"…removed 5000 against a declared limit of 500; explained by refill, not raised"*. Verdict unchanged.

**The gap.** `crossedLimits` in `internal/rules/rules.go` skips a relation the
refill pattern has explained. So a customer who declared "no more than 500 rows
of `orders` may go in a window" is never told that 5,000 went, if something
inserted rows into `orders` afterwards. That may be the right precedence — a
refill is what a reload looks like — but it is silent, and silence is the one
thing a declared ceiling was meant to remove.

**Why now.** The customer's own limit is the mechanism the whole MVP leads
with: *you tell us what is normal for each table, and we tell you when it is
exceeded*. Today there is a case where that promise is not kept and the
customer is not told. The fix does not change what Quell decides — it changes
whether the record says why. Greg's answer settled that Quell is a monitor: an
operator investigates an alert. An operator investigating "why did nothing
fire when 5,000 rows went?" needs the answer to be in the record, not in the
source code.

**If we skip it.** The first customer who sets a limit, watches it get
exceeded, and gets no alert will ask why. Today the honest answer is "the code
decided it looked like a reload, and it did not write that down anywhere".
That is the moment a customer stops trusting the limits they set — and the
limits are the product.

**The smallest change.** Keep the precedence; make it visible. When a refilled
relation also crossed its ceiling, the deletion finding's `declared-limit`
check says so: *"orders removed 5,000 against a declared limit of 500; explained
by refill, not raised."* One `Check` in `declaredLimitCheck`, no verdict change.

**What it unblocks.** A per-table `"strict": true` in `-limits` later flips the
precedence for tables the customer never reloads — one field, one condition,
and the check text already exists to explain either outcome.

**Test.** In `internal/rules`: a window that deletes over the ceiling and
refills → verdict unchanged, check detail contains "explained by refill".

---

## D-1 and D-2 — The window has no contract, so the ceiling has no unit · half a day

**Done 2026-09-01.** The contract is in `MVP-REQUIREMENTS.md` MR-1; every finding carries `window_closed_by` (`"end of input"` or `"idle 2s"`), flat rather than nested; the `-limits` help says "per window" and what a window is.

**The gap.** A ceiling is "rows per window", and nothing says when a window
closes. On the direct path it is whatever the ledger holds between two runs of
`quell`; on the bus path it is a 2-second gap in *arrival* (`-idle`), which is
not a gap in *commit* time. Two reviews found this independently.

**Why now.** Every limit a customer will ever write is "so many rows per
window". If *window* has no definition, the number has no meaning: "500 rows
per window" is a different rule at a 1-minute cadence and a 1-hour cadence,
and today it is the same number with nothing to say which. This has to be
decided before the first customer writes a limit, not after — because the
moment we define the window later, every limit written before that day was
written against a different meaning, and all of them have to be revisited.
Deciding it now is half a day. Deciding it after customers have limits is a
migration.

**If we skip it.** Two things. The onboarding conversation — "what limit should
I set for this table?" — has no answer, because the question "per what?" has
none. And an attacker who spreads a delete across two windows steps under the
limit, and we cannot even say what "two windows" means. This is also the item
both outside reviews flagged as the one that decides whether "monitoring MVP"
is a claim we can make.

**What was measured, so nobody re-argues it.** Splitting the corpus into
windows by commit-time gaps *erases* two authored detections and *gains* one
false positive (`TestSplittingByCommitGapsChangesDetection`). A time split is
not a free improvement; it is a trade that currently loses. So the answer is
not "add a clever window rule" — it is to write down the simple one we have
and stamp it on every finding.

**The smallest change.** State the contract and carry it on the finding.

1. The contract, in [`MVP-REQUIREMENTS.md`](MVP-REQUIREMENTS.md) MR-1: *a window
   is what one run of `quell` judges* — the ledger since the last run on the
   direct path (the operator's cadence **is** the window), an arrival gap of
   `-idle` on the bus path. "Rows per window" means rows per that.
2. The code: a finding already carries the span it observed. Add
   `window.closed_by` — `"end of ledger"` or `"idle 2s"` — so every finding says
   which rule bounded it, and the ceiling it was judged against is readable
   beside the window it was judged over.

**What it unblocks.** A third closing rule — a fixed commit-time window, or N
transactions — is one more `closed_by` value, and the corpus measurement above
is the bar it has to clear before it becomes the default.

**Test.** `cmd/quell`: a ledger run reports `closed_by: end of ledger`; a bus
run with `-idle` reports the idle value. `internal/rules`: identity is unchanged
by `closed_by` (it is context, not evidence).

---

## The corpus does not grade the declared-ceiling path · 2 hours

**Done 2026-09-01.** `TestTheDeletionDetectorAgainstTheCorpusWithDeclaredCeilings` pins what a tenth-of-table stand-in ceiling produces: 8 malicious caught (including the two the proportion path misses), 7 benign purges named — the stand-in being too low for purge tables, which is what a per-table declaration is for.

**The gap.** The overwrite and copy detectors are graded against the labelled
corpus *with* ceilings (`TestTheOverwriteDetectorAgainstTheCorpus`). The
deletion detector — the one the demo leads with — is graded only through the
proportion path; its `Config.Limits` path is proven by unit tests alone. The
path a customer will actually configure is the one the corpus never sees.

**Why now.** The regression suite is what lets anyone change the code without
re-running the demo by hand. Right now it has a hole exactly under the
detection shown to management first.

**If we skip it.** Someone changes the deletion detector, every test passes,
and the demo's second beat stops firing. We found this class of failure once
already this week — a board that disagreed with its own terminal — and it was
caught by opening a browser, not by a test.

**The smallest change.** A sibling test for deletion: derive a `Limits` map from
each scenario's table sizes (a fixed fraction), run the corpus, and pin the
result the way the overwrite test does — malicious scenarios caught, benign mix
known. Any drift then fails a test rather than a demo.

**Test.** That is the change.

---

## D-5 — A coverage gap never reaches the platform · 1 day

**Done 2026-09-01.** `quell-stream -signal <path>` writes `quell.coverage_gap` (INFO, confidence 1) when the slot is lost or gone and removes it when healthy; `signal.Write` is now the one writer for both commands. Not wired to the demo board — no beat drops a slot. **Corrected 2026-09-02 (#215)** after outside review: each gap is a timed observation whose slot, reason, `observed_at` and last acknowledged position are in its identity and on the signal; `window_closed_by` now reaches the signal too; `RulesetVersion` 4 → 5. See [`reviews/REVIEW-RESPONSE-PRS-209-214.md`](reviews/REVIEW-RESPONSE-PRS-209-214.md). **Corrected again (#216):** the gap's boundary is the ledger's last accepted position, not the server's `confirmed_flush_lsn`, which can trail it and vanishes with the slot; the server's position is carried separately; `RulesetVersion` 6. See [`reviews/REVIEW-RESPONSE-PR-215.md`](reviews/REVIEW-RESPONSE-PR-215.md). **And again (#217):** the boundary names its lineage, and the gap's sentence is built from the same record as its check; `RulesetVersion` 7. See [`reviews/REVIEW-RESPONSE-PR-216.md`](reviews/REVIEW-RESPONSE-PR-216.md).

**The gap.** When the server discards write-ahead log the slot still needed, or
the slot disappears, `quell-stream` prints `COVERAGE GAP` and says silence is no
longer evidence. That reaches a terminal. It does not reach the board, so on the
board a blind hour and a quiet hour look the same — the one confusion a monitor
cannot afford.

**Why now.** This is the largest item and the most important, and the two are
related: it is the one that turns Quell from a detector into a monitor. Greg's
answer — "they are investigating an alert" — means an operator acts only when
the board tells them to. So silence on the board has to mean *nothing happened*.
Today it can also mean *Quell could not see for a while*, and the board draws
those two identically. An operator will never be alerted to the thing that
stops alerts. Everything else Quell does — the durable ledger, the
acknowledge-only-after-disk rule, the three detectors — exists so that silence
can be trusted. This is the step that lets the platform *see* that guarantee
rather than take our word for it.

**If we skip it.** An ordinary operations mistake — a slot dropped during
maintenance, a disk pressure setting that lets PostgreSQL discard log — leaves
the board green for as long as nobody looks at a terminal. An attacker who
knows this has a simpler move than evading detection: cause a gap, then act
inside it. Quell would print one line to a console and the board would show a
quiet day. For a product whose claim is "you will know", that is the one
failure that makes the claim false.

**The smallest change.** One more signal. `quell-stream` writes
`detector_id: quell.coverage_gap` through `internal/signal` to a `-signal` path,
exactly as `quell` writes a finding, carrying the last acknowledged position and
the reason (`wal_status=lost`, slot missing). `quell-ui` renders any signal it
is given; the platform's incident manager is what it is for.

**What it unblocks.** The platform can correlate a gap with the silence that
followed it — which is the difference between "nothing happened" and "we could
not see".

**Test.** `internal/retention` already models both conditions; assert that
each produces a signal file with that detector id, and that a healthy slot
produces none.


---

# Deferred, with a trigger

Not gaps — decisions taken to *not* build yet, each with the event that reopens it.

## Gap reporting during retries · half a day to a day

**Decided 2026-09-02**, with the outside reviewer's agreement, after PR #217.

**What is true.** With `quell-stream -attempts 0`, a lost or missing slot is
retried without end and the coverage reporter — which runs when the stream
ends — is never reached, so no gap signal is written while that outage is
active. Reproduced by the review.

**What exists instead.** At the first failed connection of a run of failures,
`quell-stream` prints that no gap signal is written while reconnecting and that
Elastio's liveness expectation is what notices the silence
(`TestRetryingSaysThePlatformMustNoticeTheSilence`).

**Why it is deferred.** The reference deployment runs `quell-stream` per
window, and every exit reports. And a lost slot is only one way a source goes
silent: a dead process, a rebooted host, a partition — no reporter inside the
process can speak from any of them. The thing that catches every cause of
silence is the platform expecting each source to speak, and that is Elastio's
(the split is in [`design/integration.md`](design/integration.md) §12.2.1).
Building the in-lifecycle reporter fixes one cause of silence at the wrong
layer.

**The trigger.** A customer running `quell-stream` as a single long-lived
process. Then: observe retention after a failed attempt and write the signal
before the backoff; keep doing so with `-attempts 0`; clear on a healthy
reconnect without waiting for the stream to end; leave the signal untouched
when retention cannot be observed. Pin all three with an injected observer.
No version bump — it changes when the signal is written, not what it says.

**Cheaper first steps, if wanted before the trigger:** observe the slot once
at startup before streaming (clears a stale gap on restart, reports a gap
immediately when started against a lost slot), and refuse `-signal` together
with `-attempts 0` so the combination that cannot report fails loudly at
start. About an hour.

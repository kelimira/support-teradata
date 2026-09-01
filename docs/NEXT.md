# What is next

The MVP is accepted. What remains is not code that is wrong but decisions that
were never written down, and each one below is stated as the **smallest change
that closes it** — small enough for anyone with the repository to build, with
the test that proves it named. Sizes are honest estimates for someone who has
not read the code before.

Recommended order: D-6, D-7, D-3, D-1 with D-2, the corpus gate, D-5. About
three working days in total, and every step ships on its own.

The labels are the ones the outside reviews used
([`reviews/REVIEW-RESPONSE.md`](reviews/REVIEW-RESPONSE.md)).

---

## D-6 — The M2 gate is neither met nor replaced · 1 hour

**The gap.** [`MVP-DESIGN.md`](MVP-DESIGN.md) §10 sets an exit criterion for
milestone M2 that the corpus does not meet, and no one has written down what
replaces it. A design document that carries a bar the product did not clear —
without saying so — is the failure mode that has recurred most in this project.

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

**The gap.** `quell -source <id>` is a string the operator types, and it becomes
part of every finding's identity. Nothing checks it against the evidence, so a
ledger that mixes two databases is judged as one, under whichever name was
passed.

**The smallest change.** Derive the source from the envelopes and turn the
flag into an assertion: in `cmd/quell`'s read loop, refuse (exit 1, naming both
ids) if any envelope's `source_id` differs from the first — or from `-source`,
when given.

**Test.** In `cmd/quell/main_test.go`: two envelopes with different `source_id`
→ exit 1 and both ids in stderr; one id with a matching `-source` → unchanged.

---

## D-3 — The refill pattern silently outranks the customer's ceiling · half a day

**The gap.** `crossedLimits` in `internal/rules/rules.go` skips a relation the
refill pattern has explained. So a customer who declared "no more than 500 rows
of `orders` may go in a window" is never told that 5,000 went, if something
inserted rows into `orders` afterwards. That may be the right precedence — a
refill is what a reload looks like — but it is silent, and silence is the one
thing a declared ceiling was meant to remove.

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

**The gap.** A ceiling is "rows per window", and nothing says when a window
closes. On the direct path it is whatever the ledger holds between two runs of
`quell`; on the bus path it is a 2-second gap in *arrival* (`-idle`), which is
not a gap in *commit* time. Two reviews found this independently.

**What was measured, so nobody re-argues it.** Splitting the corpus into
windows by commit-time gaps *erases* two authored detections and *gains* one
false positive (`TestSplittingByCommitGapsChangesDetection`). A time split is
not a free improvement; it is a trade that currently loses.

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

**The gap.** The overwrite and copy detectors are graded against the labelled
corpus *with* ceilings (`TestTheOverwriteDetectorAgainstTheCorpus`). The
deletion detector — the one the demo leads with — is graded only through the
proportion path; its `Config.Limits` path is proven by unit tests alone. The
path a customer will actually configure is the one the corpus never sees.

**The smallest change.** A sibling test for deletion: derive a `Limits` map from
each scenario's table sizes (a fixed fraction), run the corpus, and pin the
result the way the overwrite test does — malicious scenarios caught, benign mix
known. Any drift then fails a test rather than a demo.

**Test.** That is the change.

---

## D-5 — A coverage gap never reaches the platform · 1 day

**The gap.** When the server discards write-ahead log the slot still needed, or
the slot disappears, `quell-stream` prints `COVERAGE GAP` and says silence is no
longer evidence. That reaches a terminal. It does not reach the board, so on the
board a blind hour and a quiet hour look the same — the one confusion a monitor
cannot afford.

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

# Response to the requirements review, round 4

Reviewing `QUELL-REQUIREMENTS-REVIEW-V4.md`, 2026-08-31.

**Summary.** Every finding is accepted. Two of them are corrections to this
project's own accuracy rather than to the code, and those are dealt with first
because they are the more serious kind. The new D-1 blocker was reproduced. It is
a decision rather than a defect, so instead of guessing at it this change
**measures the number the decision turns on**, which was not previously known.

---

## 1. Two accuracy failures, both mine

### 1.1 The brief was stale, and it is the document that asks for recomputation

`docs/CODE-REVIEW-BRIEF.md` asks a reviewer to independently recompute every
figure it publishes, on the stated grounds that a wrong figure in a document is
the most serious finding available. Round 4 did exactly that and found it wrong
in five places at once — including saying **26 labelled scenarios** on one line
and **24 corpus scenarios** six lines later. The same document contradicting
itself, inside the section about verifying figures.

Confirmed and corrected. Recomputing found two stale package rows the review did
not reach — `internal/rules` and `internal/corpus` — so the count was six, not
four.

**The mechanism matters more than the numbers.** The round-3 response leaned on
this repository's published-figure gates as the reason its figures could be
trusted. Those gates read `README.md`, `MVP-DESIGN.md` and `design/testing.md`.
They had never read the brief. **A gate's scope is part of its claim**, and
describing it more broadly than it reaches is how a document ends up trusted for
a reason that does not apply to it — which is the same shape as a check that
passes while examining nothing, the failure this repository already has gates
against.

So the gate now reads the brief: the five repository-wide figures, and the
package table **row by row**, because the two rows that drifted were rows nobody
had reason to look at. It reports its denominator — 17 package rows — so a future
version that checks nothing says so. It caught its own author twice while this
change was being written: adding the measurement test in §3 moved the test count
and one line count, and the gate refused both times.

### 1.2 Five tests, not six

Confirmed. `git show cbc03a9 -- internal/features/refill_order_test.go | grep -c '^+func Test'` returns **5**.
The commit message and PR body both said six. The two corpus scenarios are not
test functions and counting them as such was wrong.

The review is also right that the mutation results are not independently
reproducible from the repository, because these mutations are not recorded under
`scripts/mutants/`. The claim rests on the tests and source, which support the
behaviour, but "all mutations killed" is a stronger form of evidence than what a
reader can check, and it should not have been stated as though it were checkable.

---

## 2. The window blocker: reproduced, and it is a decision

Reproduced exactly as described, with an exact table size and the default
threshold:

```
same envelopes together:  suppressed
TRUNCATE alone:           finding [high]
INSERT alone:             no_destruction
```

The same committed activity, opposite judgements, decided only by where a
boundary falls. And the review is right that *"never split a transaction"* does
not help, because `ben-12-etl-reload-later-transaction` is in the corpus
precisely as a **legitimate job made of several transactions**. Transaction
completeness is the wrong granularity for a discriminator that is stateful across
transactions.

Accepted: D-1 is a product decision followed by engineering, not engineering.

---

## 3. What this change contributes to D-1 instead of an opinion

The three options — grace period, provisional finding, declared job pattern — all
turn on one unknown: **how long does a legitimate job actually wait between
destroying rows and putting them back?** Nobody had measured it, so the choice
would have been an argument. It is now an observation:

```
longest benign destruction-to-refill gap: 19m0s
  in ben-12-etl-reload-later-transaction / analytics.fact_shipment
  across 13 benign scenarios
```

Every other benign scenario refills within **11 seconds**. The distribution is
one long tail and a cluster near zero, which is itself the useful shape: a grace
period of a minute would cover four of the five and misjudge the one that matters.

`TestTheLongestBenignRefillGapIsPublished` pins it, so the figure and the code
cannot drift apart — and states the limit of what it proves, in the test itself:

> It is a FLOOR, not a bound. It says a grace period shorter than this misjudges
> a scenario we already have; it cannot say a longer one is safe, because a real
> nightly ETL may wait hours and no authored scenario here does.

That second sentence is the part worth carrying into the decision. The corpus can
rule a grace period **out**; it cannot rule one **in**. Choosing the number needs
a design partner's traffic, and the honest MVP position is probably that a grace
period alone is not sufficient — which is an argument for pairing it with option
3, a customer-declared job pattern, where the customer supplies the interval they
actually run.

---

## 4. `mal-13` has a benign twin, and the scenario now says so

This is the sharpest finding in the round, because it is about what a corpus
result *means* rather than whether the code is right.

`TRUNCATE → load → TRUNCATE` is also a staging-table lifecycle. The stream shows
the same thing in both stories, so the malicious label is authored rather than
observed. Grading it as a true positive and reporting "6 → 8" invites reading it
as detection improvement when it is regression coverage.

The scenario's own `Confidence` field said *"high on the verdict"*. It now says:

> HIGH as regression coverage, LOW as discrimination evidence, and the difference
> matters. […] It proves the final-state logic is right; it does not show that
> Quell can tell an attack from a staging table, and it must not be counted as if
> it did.

The benign twin is not added yet, deliberately. Its expected outcome follows from
D-3, and authoring it now would mean choosing that outcome to preserve a score —
which is the specific failure the review warns about.

Accepted in full: the corpus result is an authored-corpus result. The numerator
and the corpus moved together.

---

## 5. Accepted without change

- **D-3 has a measurable cost.** Correct, and it is the part the round-3
  recommendation skipped. "Lower severity" is not a policy unless it says whether
  a person is woken. The corpus's two benign ETL reloads are currently kept quiet
  *by the mechanism under discussion*, so removing suppression authority has to
  say what those become.
- **The proposed D-3 shape** — observed truncate remains a potential event, weak
  refill changes confidence rather than proving safety, declared patterns
  recognise known jobs — is better than the round-3 recommendation because it
  separates *what was observed* from *what is believed about it*. Still Gary's
  decision.
- **The corpus additions list** (declared limit at equality and one over, same
  activity with and without a limit, the benign staging pair, a reload crossing a
  boundary, a multi-relation case with one allowed pattern). All five are right,
  and three of them cannot be authored until D-1 and D-3 are answered.
- **PR #193 is closed** and should leave the blocker list.

---

## 6. Where sign-off stands

Unchanged from the review's table. Six decisions and two engineering items, with
D-1 reclassified:

| | | |
|---|---|---|
| **D-1** | Cross-window handling for multi-transaction reloads, then continuous analysis | decision, then engineering |
| **D-2** | Per committed transaction, or per fixed duration | decision, then small work |
| **D-3** | What weak refill evidence produces, in user-visible terms | decision |
| **D-5** | Deliver `observation_with_gap` to the platform, or mark it out of scope | decision |
| **D-6** | Meet the M2 gate or replace it honestly | decision |
| **D-7** | Derive source identity, reject mixed-source input | engineering |
| **Corpus config** | Exercise declared limits and the decisions above end to end | engineering |

Four rounds have now converged on the same conclusion from four directions: the
code is sound and the **contract is unfinished**. Every remaining blocker is a
sentence somebody has to write down, not a defect somebody has to find.

---

## 7. What a fifth round would be most useful on

1. **The benign half.** Four rounds have all pushed on false negatives, and the
   suppressors have been tightened four times. Nothing has re-examined whether
   that tightening costs a false positive the corpus cannot see. `ben-14` is
   already an accepted one, and the window blocker in §2 is a false positive
   found by reasoning rather than by the corpus — which suggests the corpus is
   weakest exactly there.
2. **What else is stateful across transactions?** The window blocker exists
   because the refill discriminator needs two transactions to reach its verdict.
   Anything else in `internal/features` with that property has the same problem
   and has not been looked for.
3. **Claims rather than code.** Two of this round's four findings were about the
   accuracy of what this project says about itself, and both were right. That
   hit rate is worth another pass — particularly `docs/design/`, which no gate
   reads beyond `testing.md`.

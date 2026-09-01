# Response to the requirements review, round 5

Reviewing `QUELL-REQUIREMENTS-REVIEW-V5.md`, 2026-08-31.

**Summary.** Every finding is accepted. Three of the four are defects in work
added by the previous round's response, including a gate that fails open in
exactly the way it was written to prevent. All three are fixed. The churn
blocker is a decision and is not, though the illustrative fixture in the review
does not demonstrate it and the corrected one is below. Fixing the measurement
also changed what it says: the maximum survives, the denominator does not, and
the denominator turns out to be the more interesting number.

---

## 1. The gate failed open, and that is the worst of these

`TestTheCodeReviewBriefIsCurrent` was added last round to stop a document being
trusted for a reason that did not apply to it. It then did the same thing.

Reproduced: renaming a row to `internal/features-v2` made it stop matching, and
the test **passed**, logging `16 package rows` instead of 17.

> Reporting a denominator is useful only if an unexpected denominator fails.

That sentence is the whole finding. The gate reported its denominator and never
asserted it — so it announced its own vacuity and passed anyway. This is the
third time this project has hit the shape and the first time inside a check
built to catch it.

**Fixed to fail closed, in both directions.** Rows are matched loosely and any
row naming an `internal/` path that will not parse is an error rather than a
skip; every listed path must exist; and the package set is compared against the
tree, so a row that is *deleted* fails as surely as one that is renamed. Both
mutations were run and both now fail.

The reverse check found something on its first run: **`internal/source` had no
row at all**, in a table described as covering every internal package. Four
rounds of reviewers, including this one, read past it. It is there now.

## 2. The measurement followed the wrong transition — and fixing it changed the answer

Accepted without reservation. The old test recorded the first `INSERT` after any
destruction. The discriminator requires the *deleted identities* back at the
reload ratio, so ordinary insert traffic never satisfies it, and three of the
five scenarios counted are never refilled at any duration. "A one-minute grace
period covers four of five" was false about this detector.

Rewritten to replay growing prefixes through `features.Compute` and ask the
question the rule asks: *has the destruction stopped being unexplained?*

```
longest benign destruction-to-explained gap: 19m0s, in ben-12-etl-reload-later-transaction.
2 of 13 benign scenarios ever become explained at all; the rest are never
suppressed by refill at any duration.
```

Two things worth pulling out.

**The maximum survives; the distribution did not.** 19 minutes was right for the
reason the review gave — it comes from a genuine truncate-and-reload cycle. What
was wrong was everything around it.

**The corrected denominator is the finding.** The refill discriminator explains
**2 of 13** benign scenarios.

> **Corrected by round 6.** The sentence that followed here said the other eleven
> "are handled by proportion and the reporting threshold". That is not what they
> are. At the rule and signal boundaries they are eight `undecidable`/INFO
> outcomes, two with no destruction at all, and one HIGH finding. Being quiet
> because a verdict could not be reached is not the same as being explained, and
> the conclusion drawn from it — that reducing refill's authority is therefore
> cheap — does not follow from this denominator.

One further correction, self-inflicted: the first rewrite stopped at each
scenario's *first* explained transition and reported 41s. `ben-12` reloads more
than once, and a grace period has to survive the worst wait in a job, not the
first. Measuring every cycle returns 19m. Both wrong answers looked reasonable,
which is the argument for pinning the number in a test rather than a document.

## 3. The churn blocker: accepted, with a corrected reproduction

The mechanism is exactly as described and is the mirror of the reload problem:
refill needs `DELETE → INSERT` provenance across a boundary, churn needs
`INSERT → DELETE`. `insertedKeys` lives inside one call to `features.Compute`.

> **Corrected by round 6: the review's fixture was valid and this paragraph was
> wrong.** It claimed `table size: 100` makes the together case a finding via
> proportion regardless of churn. It does not — `unexplainedShare` subtracts
> churn before the proportion decision, so stored removal is zero and the
> verdict is `below_threshold`, exactly as the review said.
>
> The error was a bare `rules.Config{Limits: ...}` in the probe, which leaves
> `ProportionThreshold` at 0 so everything falls through to a finding. The cause
> was misattributed to proportion, and the size and the config were then changed
> together — so the claim about size 100 was never tested with a correct config.
> Both 100 and 1000 demonstrate the blocker.

The mechanism is clearest with a table large enough that the declared limit is
the only thing that can decide:

```
table size 1000, declared limit 50, INSERT 100 then DELETE those same 100

together:  churn=100  stored=0    below_threshold   [none]
split:     churn=0    stored=100  finding           [high]
           "100 rows deleted, and public.orders removed 100 against a declared limit of 50"
```

A routine temporary-table cleanup becomes a HIGH declared-limit finding solely
because of where a boundary fell. Accepted as a D-1 blocker; not decided here,
because the three options the review lists are product choices.

The review's third option is the one worth weighing: *treat a boundary with no
prior creation history as uncertainty rather than confidently calling every
deletion stored-data loss.* That is cheaper than retaining state and it fails in
the safe direction — an `undecidable` at a boundary rather than a HIGH.

## 4. Signal boundary: measured, and the README now says which layer it means

Confirmed: 1 HIGH, 8 INFO, 4 silent across the 13 benign scenarios, against 1
finding in the gate.

The review is careful that eight INFO is not eight false positives, and that
matters — `undecidable` becoming INFO is deliberate, and INFO may never reach a
person. What was wrong is quoting a **finding** rate in a sentence a reader takes
as an **alert** rate. The README now states both and says which is which.

`TestTheBenignSignalMixIsKnown` pins the mix so the two cannot drift apart. It
asserts the number is *known*, not that it is acceptable — that is D-3 and D-5.

Accepted in full: the M2/D-6 gate should name its boundary, and measure the rule
layer, the signal layer, and eventually the platform layer separately.

## 5. Claims narrowed

| Claim | Now |
|---|---|
| "The write-ahead log measures it **exactly**" (README, CLAUDE.md, MVP-DESIGN) | narrowed to counting the committed row-level `DELETE` changes it carries, and naming what it does not carry: a `TRUNCATE` row count, a table size, destructive DDL |
| "Discriminators annotate the signal rather than gate it" (README) | marked as the proposed D-3 direction, not present behaviour — a suppressor produces `VerdictSuppressed` and `signal.FromFinding` emits nothing for it, so it still gates |
| "`make rules` fails the build on the first [false positive]" (design/rules.md) | first **unaccepted** one; `ben-14` is named in the gate, so zero is the target rather than the measurement |
| `design/features.md` grading `6/11/1` | `8/11/1`, with the old figure kept and dated |
| `design/testing.md` "21 scenarios", "18 of 24" | 23 and 26 |

The review's broader point stands and is not fully closed: the gate reads the
brief, README, MVP-DESIGN and parts of `design/testing.md`. It does not read the
rest of `docs/design/`, so present-tense measurements there are current by
inspection rather than by construction. Extending it further is worthwhile; the
honest statement today is that the gate's scope is those four documents.

---

## 6. Where sign-off stands

Unchanged, with D-1 now carrying two directions of cross-boundary state:

| | | |
|---|---|---|
| **D-1** | State carried across windows, for refill **and** churn, then continuous analysis | decision, then engineering |
| **D-2** | Per committed transaction, or per fixed duration | decision, then small work |
| **D-3** | What weak refill and uncertainty produce: signal, event, alert, or silence | decision |
| **D-5** | What the platform does with INFO and `observation_with_gap`, or explicit deferral | decision |
| **D-6** | Meet or replace M2, with a gate that names its boundary | decision |
| **D-7** | Derive source identity, reject mixed-source input | engineering |
| **Corpus config** | Declared limits, cross-window refill and churn, paired benign cases | engineering |

## 7. What a sixth round would be most useful on

1. **The rest of the cross-boundary surface.** Two directions of state have now
   been found by looking for them, one per round. `internal/features` holds
   `keyColumns`, `destroyedYet`, `insertedAfterDestruction` and the key-shape
   accumulators, and each is window-scoped. Which of them changes a verdict when
   a boundary moves?
2. **The corrected denominator's consequences.** If refill explains only 2 of 13
   benign scenarios, then eleven are held quiet by the proportion threshold — and
   nothing in five rounds has tested how close those eleven sit to it. `mal-03`
   at 0.570 against a purge at 0.573 is already documented as inseparable; how
   many benign scenarios are within a few points of the line?
3. **This project's claims, again.** Rounds 4 and 5 each found two, and round 5
   found them in work written to fix round 4. The hit rate has not dropped.

# Response to the requirements review, round 6

Reviewing `QUELL-REQUIREMENTS-REVIEW-V6.md`, 2026-08-31.

**Summary.** Every finding is accepted. Two of them are corrections to the
round-5 response, and one of those is a case where that response *corrected the
reviewer and was itself wrong* — the sharpest kind of error available here, and
the one worth reading first. The main finding is that "1 of 25" was a true
sentence used to support a false conclusion, and re-measuring against the window
the product actually uses gives a worse answer than the review reports.

---

## 1. I corrected the reviewer, and I was wrong

Round 5 said the review's `table size: 100` churn fixture "does not show it",
claiming proportion would be 100% and the together case a finding regardless of
churn. Round 6 says that is wrong. It is:

```
size 100 together: churn=100 verdict=below_threshold [none]
size 100 split:    churn=0   verdict=finding [high]
```

The reviewer's original fixture was valid. `unexplainedShare` subtracts churn
*before* the proportion decision, so stored removal is zero and the verdict is
`below_threshold` — exactly as they said.

**The mechanism of the error is the useful part.** The probe used a bare
`rules.Config{Limits: ...}`, which leaves `ProportionThreshold` at **0**, so
every verdict falls through to a finding. Seeing `finding`, I reasoned to a cause
— proportion is 100% — that was plausible and wrong, then changed the table size
*and* the config in the same step and never re-tested size 100 with a correct
config. A wrong diagnosis, confirmed by a fix that worked for a different reason.

That is a two-step failure with a one-step guard: **change one thing.** It is
also the fourth time in this review series that something was right by accident
before it was right, and the second time the accident was mine correcting someone
else.

`docs/REVIEW-RESPONSE-R5.md` now carries the correction inline rather than a
silent edit, because a response that quietly rewrites its own errors is worth
less than one that shows them.

## 2. "The other eleven are handled by proportion" — also wrong

Round 5 concluded that because refill explains only 2 of 13 benign scenarios, the
other eleven "are handled by proportion and the reporting threshold", and
therefore reducing refill's authority is cheap.

They are not handled. At the rule and signal boundaries they are eight
`undecidable`/INFO outcomes, two with no destruction at all, and one HIGH
finding. **Being quiet because a verdict could not be reached is not the same as
being explained**, and the conclusion does not follow from the denominator. The
denominator is still a real and interesting fact; the inference on top of it was
not.

Corrected in place in the round-5 response.

## 3. The main finding: a true sentence supporting a false conclusion

"1 of 25 multi-transaction scenarios escalates at some cut" is reproducible and
correct. Using it to say the blast radius is small is not, and the review is
right about why: `TestBoundaryEscalationAcrossTheCorpus` cuts a scenario **in
two**, which is not what the product does. `quell-stream` closes a window after
`-idle`, two seconds by default.

Re-measured against that rule, and the answer is worse than the review's:

```
at the 2s default window, across 13 benign scenarios:

  ben-12-etl-reload-later-transaction   suppressed whole  ->  52 windows, 4 HIGH findings
  ben-14-test-data-reseed               finding whole     ->   8 windows, 4 HIGH findings
```

The review reports ben-12's four. It does not report `ben-14`, and the two are
different in kind, so the new test pins them **separately** rather than as a
total of eight:

- **Newly wrong** — `ben-12` is correctly explained as a whole job and alerts
  four times a run under the default window, one per nightly `TRUNCATE`. The
  `suppressed` verdict it earns is not reachable by the default window at all.
- **Already wrong, now louder** — `ben-14` is the corpus's one accepted false
  positive at whole-window scale. Windowing multiplies it 1 → 4. The window
  contract does not create this one; it amplifies it.

Reporting "8" would overstate the new damage; reporting only "4" hides that the
accepted false positive is four alerts in practice. Both numbers are now pinned
and move only with a D-1 decision.

**A blast radius is a count of alerts, not a count of scenarios.** My measurement
counted scenarios and I read it as alerts. That is the whole of the error, and it
is worth stating plainly because the number itself was never wrong.

## 4. The brief's stale figure, and why adding a fourth gate would be the wrong fix

Confirmed: the brief still said 6 true positives against a floor of 6. It is 8
against 8.

This is the **third consecutive round** in which this document has carried a
stale figure, each caught by a reader rather than a gate, and each fixed by
adding one more number to the gate. That pattern is the finding. The figure's
home is `docs/design/rules.md` §6.8 and `make rules`; the brief was restating it,
and a restated measurement is a copy that rots.

So the brief no longer restates it. It keeps the claim a reviewer needs — the M2
gate is not met, and why — and points at where the numbers are measured. A
pointer cannot drift. Adding a fourth number to the gate would have fixed this
instance and left the generator alone.

---

## 5. Where sign-off stands

Unchanged in substance; D-1 and D-2 remain blockers, and this round makes D-1's
cost concrete rather than theoretical:

| | | |
|---|---|---|
| **D-1** | State across windows for refill **and** churn; what a user sees while a benign reload is incomplete | decision, then engineering |
| **D-2** | Per committed transaction, or per fixed duration | decision, then small work |
| **D-3** | What weak refill and uncertainty produce: signal, event, alert, or silence | decision |
| **D-5** | What the platform does with INFO and `observation_with_gap` | decision |
| **D-6** | Meet or replace M2, with a gate that names its boundary | decision |
| **D-7** | Derive source identity, reject mixed-source input | engineering |
| **Corpus config** | Declared limits, cross-window refill and churn, paired benign cases | engineering |

The concrete version of D-1 is now: **at the shipped default, one legitimate
nightly ETL produces four HIGH findings per run.** That is not a design concern
to be weighed against others; for the one benign multi-transaction job in the
corpus, the default window is wrong every night.

## 6. What a seventh round would be most useful on

1. **The other windowing parameter.** This round measured the 2s `-idle`
   default. Nothing has asked what `-idle` value, if any, makes the corpus
   behave — or whether one exists, given the 19-minute gap in `ben-12` and the
   2-second default that produced it.
2. **Malicious scenarios under the same window.** Everything here measured
   benign cost. Windowing that splits a legitimate reload also splits an attack:
   does any malicious scenario become *quieter* at the 2s default? A false
   negative created by the window contract would be worse than the four false
   positives it creates.
3. **This project's inferences, not just its figures.** Rounds 4 and 5 found
   stale numbers. Round 6 found two cases where the number was right and the
   sentence built on it was wrong. That is a harder class and the hit rate on it
   is currently two for two.

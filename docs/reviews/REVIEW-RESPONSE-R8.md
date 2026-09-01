# Response to the requirements review, round 8

Reviewing `QUELL-REQUIREMENTS-REVIEW-V8.md`, 2026-08-31. One critical finding,
accepted in full.

---

## The finding, and it reverses my round-7 correction

The review is right. Splitting a scenario and judging every window against the
table size the scenario *opened* with is wrong after the first window, and it is
what produced my correction last round.

```
mix-01-abrupt-onset-quiet-baseline
  opens at                      600 rows
  120 baseline transactions      +360 inserted, -40 deleted
  holds before the attack        920 rows
  attack removes                 540 rows

  against the stale 600:   540 / 600 = 90.0%  ->  finding
  against the real 920:    540 / 920 = 58.7%  ->  below the 60% threshold, silent
```

Both figures reproduce exactly. So **both `mix-01` and `mix-02` lose their
detections** under a commit-gap boundary, and the fall is **8/11 → 6/11**, as the
review said in round 7 and I disputed.

Fixed: the denominator now advances with the window. `advance()` carries each
relation's size forward over the window just judged, so the next window is
measured against the rows the table then holds. The mutation that skips it was
run and fails, reporting one erased detection instead of two.

## How the error happened, because that is the reusable part

Round 7 listed "initial table size reused for later windows" among the minors and
resolved it **"left as is — recomputing changed no published number"**.

That sentence was taken from the review's own text rather than checked. And it
was the one number it did change: the 0.900 I used to contradict the review was
manufactured by the stale denominator.

The shape is specific and worth naming. **A claim that justifies not doing work
needs the same verification as a claim that justifies doing it** — more, because
nothing downstream will test it. Every other number in these eight rounds got
reproduced before use; this one was accepted precisely because accepting it meant
there was nothing to do.

`docs/REVIEW-RESPONSE-R7.md` carries the reversal inline, next to both the
correction and the dismissal that caused it, rather than being quietly edited.

## What it does not change

No new blocker. The review is explicit that this makes the existing D-1 finding
*worse*, not different: a boundary of this shape erases two authored detections
rather than one, alongside the four findings it creates on a legitimate job.

D-1 still needs one decision. This round changed the size of the number attached
to it, not the decision.

---

**Standing.** Eight rounds, and no capture, durability, ordering or replay defect
has been found since the first. Everything since has been the analysis contract —
what closes a window, what state crosses it, what a user sees — plus the accuracy
of what this project says about itself. Six decisions and two engineering items
remain, and none of them needs another review round to proceed.

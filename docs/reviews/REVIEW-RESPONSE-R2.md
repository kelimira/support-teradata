# Response to the requirements review, round 2

Reviewing `QUELL-REQUIREMENTS-REVIEW-V2.md`, 2026-08-31. As in round 1, every
finding was reproduced against the source before being accepted, and where
reproduction changed the finding the change is stated.

**Summary.** The new blocker is real, was reproduced, and is fixed with tests that
kill the corresponding mutations. Its *severity* is understated in the review and
one detail of the reproduction is wrong; both are corrected below. Five
documentation contradictions are closed. The round-2 verdict — **not ready for
sign-off** — is accepted, and the reason is now recorded in the requirements
document itself rather than contradicted by it.

---

## 1. The new blocker: confirmed, fixed, and worse than described

### It is an evasion, not only a false negative

The review calls it a false negative that "gives an attacker a direct evasion
sequence." That is right, and the scale is worth stating plainly, because the
one-row reproduction makes it look like an edge case. Measured on the real shape:

```
DELETE 1000 rows  →  INSERT the same 1000  →  DELETE them again
before: verdict = suppressed, severity none      (1000 rows gone, window "explained")
after:  verdict = finding,    severity high      (limit 500 crossed, named)
```

The rows are gone in both runs. The cost of the evasion to an attacker is one
re-insert of data they just deleted, and the reward is that the discriminator
explains their deletion for them. It defeats the declared limit specifically —
the one check a customer controls directly — because `crossedLimits` skips any
relation marked `Refilled`.

The irony is on the record: the comment directly above the defect describes this
exact class of failure and the fix that was applied for it —

> An attacker deleting during business hours got suppression for free, from
> traffic they neither controlled nor needed to generate.

That fix required the *same key* to come back. It never recorded that the key
left again.

### The reproduction's expected verdict is wrong

The review reports:

```
DELETE → INSERT → DELETE, same identity, declared limit 1:
got verdict = suppressed; want finding
```

`suppressed` is correct as the observed defect. `finding` is not the right
expectation. With churn accounted correctly, that sequence removes **one** row of
stored data: the first delete removes a pre-existing row, the insert creates a new
one, the second delete removes the row the window itself created. Stored removal
is `RowsDeleted - RowsChurned` = `2 - 1` = 1, and 1 does not exceed a limit of 1.

After the fix that sequence returns `undecidable` — suppression is gone, the
limit is consulted, and it is genuinely not crossed. The verdict flips to
`finding` at a limit of 0, or at any scale where stored removal exceeds the
ceiling. The 1000-row case above is the honest demonstration.

### The fix

Identity state is ordered rather than "ever seen", in the two places the review
names:

- **A delete revokes an earlier refill for that identity.** `refilledKeys` now
  loses the id when it is deleted again, so suppression is revocable by the same
  kind of evidence that granted it.
- **Churn counts removals, not identities.** `churnedKeys` was a set, so a row
  created and destroyed twice counted once. It is a counter now, and the identity
  is removed from `insertedKeys` on each delete, so a row must be created again
  before its destruction can be churn again.

Note the two defects point in opposite directions. The refill one is a false
negative; the churn one *understates* churn, which **overstates** stored removal —
a false-positive source. The review paired them correctly.

### Tests, and one mutation that survived the first attempt

| Test | Kills |
|---|---|
| `TestARowThatLeftAgainIsNotRefilled` | dropping the refill revocation |
| `TestAGenuineReloadIsStillARefill` | over-correcting into never suppressing |
| `TestChurnCountsEachRemovalNotEachIdentity` | churn as a set |
| `TestASecondDeleteWithoutAFreshInsertIsNotChurnAgain` | dropping the `insertedKeys` removal |
| `TestDeleteRefillDeleteDoesNotSuppressACrossedLimit` | the whole path, at the rule level |
| `TestAReloadThatLeavesTheRowsInPlaceStillSuppresses` | the test above passing by breaking the suppressor |

The fourth exists because the first three did **not** kill the mutation that drops
`delete(insertedKeys[rel], id)`: every one of them re-inserts between deletes, so
churn is 2 either way. Only a second delete with no fresh insert distinguishes
them. Reported here rather than quietly patched, because a suite that cannot see a
mutation is the thing worth knowing about.

The rule-level tests build features through `features.Compute` rather than from a
literal `features.Set`. A literal would assert the fix while bypassing the code
that had to change.

---

## 2. Documentation contradictions closed

Five of the six the review lists are corrected. They were the round-2 finding easiest to
dismiss and, by our own standard, the most serious class: a document is what
someone acts on.

| Contradiction | Now |
|---|---|
| Limit unit "decided" as a rate over a window | Reopened explicitly, with the note that a rate needs a window that has a duration and none does |
| "The MVP as scoped is complete" | Withdrawn, naming what two rounds of review found |
| Pipeline diagram labels rules YAML | Go |
| "One binary, one process" | Specified as one; the reference path is two commands, stated as a demonstration split |
| "The exact transaction where the damage began" | Marked undelivered in all three documents that claim it, with the harness result |

The sixth — whether `observation_with_gap` produces a platform signal — is D-5 and
stays open, because it is a product decision about what the platform receives.

**On the onset claim specifically.** Two estimators were built and both failed
their own harness: the naive one is spurious on 11 of 15 graded scenarios, the
threshold one is late. `rules.Observed` already says in the output that it reports
where destruction was *seen*, not where it began. The documents now say the same.
Keeping, softening or dropping the *ambition* is Gary's decision; stating that it
is not delivered is not.

---

## 3. Accepted without change

- **The proposed D-1 window design.** All four clarifications are accepted, and the
  third is the one we would have got wrong: a timer may trigger evaluation without
  changing membership, or the final window waits forever for a commit that never
  comes. The fourth is also right and worth keeping in any latency claim — a
  finding is bounded by the window only *after* the destructive transaction commits
  and is decoded, and an open transaction cannot be reported as committed
  destruction.
- **The review on the size ceiling** — `-max-transaction-bytes` is a usability fix and does not establish a
  capacity contract. M-05 stays partial. One measured support point is what a
  reference implementation owes; it is not written yet.
- **The review on signal delivery** — correct. Removing the file is right for a single-run CLI and is not
  an event-delivery design. A failure *before* `emitSignal` still leaves an old
  artifact, so the CLI contract requires the caller to observe the exit status.
- **B-01, B-02, B-03, M-03, M-04, M-06** — all still open, all still correctly
  characterised.

---

## 4. Where this leaves sign-off

Round 2's verdict is accepted. The gap between "the code is good" and "the design
can be signed off" is now visible in the requirements document rather than
contradicted by it, which was the actual requirements-control failure.

Six items block sign-off. Three are decisions, three are work that follows from
them:

| | | |
|---|---|---|
| **D-1** | What closes an analysis window while capture continues | decision, then real work |
| **D-2** | Per committed transaction, or per fixed duration | decision, small work |
| **D-3** | May refill and churn override a customer's declared ceiling | decision only |
| **D-5** | Does `observation_with_gap` reach the platform | decision, small work |
| **D-6** | Meet the M2 gate, or replace it with an honest one | decision, then documentation |
| **D-7** | Derive source identity from evidence, reject mixed input | work, no decision |

D-3 is worth flagging to whoever answers it. Today the suppressor silently
outranks the limit. This round showed what that costs when the suppressor is
wrong; even correct, "a benign pattern can veto the number the customer wrote
down" is a choice a customer should be told about rather than discover.

---

## 5. What a third round would be most useful on

1. **The fix in §1**, adversarially. It changes the discriminator that everything
   else rests on, it was written in one sitting, and the corpus did not move —
   which is either reassuring or a sign the corpus cannot see this class.
2. **The corpus's blind spots.** Twenty-four authored scenarios did not contain a
   delete-refill-delete. What else is not in them? That question is worth more
   than another pass over the rules.
3. **`internal/features` generally** — 1201 lines, the arithmetic under every
   verdict, and the source of both defects found so far.
4. **The invariants as the target**, particularly *"a suppressed finding still
   explains itself"* and *"a row count without a denominator is not a signal"*.
   Reasoning from the contract toward the code is what found this one.

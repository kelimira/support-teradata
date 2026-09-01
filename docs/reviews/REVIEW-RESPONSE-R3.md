# Response to the requirements review, round 3

Reviewing `QUELL-REQUIREMENTS-REVIEW-V3.md`, 2026-08-31. As in rounds 1 and 2,
every finding was reproduced against the source before being accepted.

**Summary.** All three round-3 findings are accepted. The truncate blocker was
reproduced and fixed, and reproducing it turned up two further revocation sites
the review did not name — one of which makes a finding state something false in
prose. `FeatureVersion` is bumped, and the contract that let the bump be missed is
rewritten, because the miss was predictable from how it was worded. Two corpus
scenarios close the blind spot; half of the corpus gap remains open and is named.
The verdict — **not ready for sign-off** — is accepted.

---

## 1. The truncate blocker: confirmed, and it had more sites than two

Reproduced exactly as described. `TRUNCATE → INSERT → TRUNCATE` returned
`suppressed` with the explanation *"every relation destroyed was repopulated"*,
about a table that was empty.

The review names one fix: reset the post-destruction insert count on a new
truncate. That is correct and necessary. Fixing it exposed two more places where
the same invariant was broken.

**A keyed row put back after a truncate and then deleted.** Without this, the
revocation is steppable — instead of a second `TRUNCATE`, delete the one row you
inserted, and the count stays at one. The delete path now decrements it, guarded,
because an insert *before* any destruction was never counted and its later delete
must not take the count below what remains.

**Keyed refill evidence surviving a truncate.** `DELETE` rows, `INSERT` them
back, then `TRUNCATE`. The verdict is right either way — the truncate branch
already reports the relation unrefilled — so this looked cosmetic. It is not.
`RefillRatio` still read **1**, and `internal/rules/rules.go:814` renders that as:

> removed rows were replaced at a ratio of 1.00, which is a reload

about a table that was just emptied. A false sentence inside a finding is worse
than a wrong number in a log, because the finding is the artefact someone acts on.

Six tests, all mutation-checked. One is worth reporting: the mutation that removes
*only* the keyed revocation survived every other test in the file, which is how
that third site was found at all. The test that kills it asserts `RefillRatio`
directly rather than the verdict, because the verdict does not move.

## 1.1 One insert as a full suppressor — not decided here

The review is right that this needs an explicit MVP policy, and right to file it
under D-3 rather than as a defect. It is not decided in this change.

For what it is worth as a recommendation: **the first option** — post-truncate
inserts may lower severity but cannot create silence. A truncate carries no row
count, so the stream cannot show that a *meaningful* reload happened; granting
full suppression authority to evidence that weak converts an imperfect monitor
into a guaranteed false negative, and one row per relation is the price.

This is the general shape of D-3, and worth putting to whoever answers it in
those terms: *how much authority does a benign-pattern discriminator have over
observed destruction and over a number the customer wrote down?* Today the answer
is "total, silently", in both directions.

---

## 2. `FeatureVersion` — accepted, and the contract rewritten

Bumped `1` → `2`. The review is right, and the miss was mine.

The more useful part is *why* it was missed, because the contract invited it:

> Bump RulesetVersion when a verdict could change for input that did not; bump
> FeatureVersion when a feature value could.

Read as two exclusive conditions, PR #191 satisfies the **first** — a verdict
changed for unchanged input — while the ruleset did not change at all. So the
wording points at the wrong constant, and the right one is reachable only by
knowing that the finding id carries both. The comment now says to ask which of the
two things that produce a verdict you edited, rather than whether a verdict moved,
and records this bump and its cause.

The UI fixtures in `testdata/ui/` keep `feature_version: "1"`. They are
hand-authored *inputs* representing stored findings, not golden outputs — a
finding produced under version 1 should keep saying so. That is the point of
stamping it.

---

## 3. The corpus: half the gap closed, half named

Two scenarios added, both the shapes that two rounds of review found and
twenty-four authored scenarios could not see:

| | |
|---|---|
| `mal-12-delete-refill-delete` | 90% of a table deleted, every row reinserted, the same rows deleted again |
| `mal-13-truncate-refill-truncate` | truncated, one row inserted, truncated again |

Both grade as true positives. The corpus result moves for the first time in this
process:

```
true positives   6 -> 8
true negatives  11
false positives  1   ben-14-test-data-reseed, accepted and named
false negatives  3   unchanged
```

Adding them moved **five published figures**, and three separate gates caught it
rather than one: the true-positive ratchet, the severity-mix ratchet, and
`TestPublishedCountsMatchTheRepository`. A fourth —
`TestThePublishedCorpusRangesHold` — caught that `prefix_extent`'s published
maximum was no longer true (0.92 → 1) and that `key_density` now reaches **2**,
which is correct: deleting 360 keys twice over a range of 360 *is* density 2, and
`docs/design/testing.md` already documents this feature reaching 5 on a
delete-and-reload cycle. Those gates are the reason a documentation claim in this
repository is worth something.

**Half the gap remains open, and this is the honest part.** The review's item 9
asks for a *configuration-aware* matrix. These two scenarios are not that:
`TestAgainstTheCorpus` still runs `rules.DefaultConfig()` with no limits, so **the
declared-limit path is still invisible to the corpus** — including the equality
and one-over boundary cases. The scenarios above prove the final-state logic; the
customer-controlled rule is still proven only by focused unit tests. Making the
corpus config-aware is a schema change to `Scenario` and the manifest, and it is
the right next piece of work rather than something to slip into this change.

While making the counts add up, one adjacent thing was fixed rather than worked
around: the published-figures gate spelled numbers through a hand-maintained word
list containing `"twentyfour": 24`, so growing the corpus required editing the
checker before the check would pass. It composes tens and units now. A gate with a
manual step between "the thing changed" and "the check works again" is a gate that
eventually gets deleted for being annoying.

---

## 4. Accepted without change

- **The classification correction.** Four product decisions and two engineering
  items is right; "three decisions, three work" was wrong, and the inconsistency
  with our own acceptance of the D-1 design is a fair catch.
- **D-5 may be deferred rather than implemented**, provided it is marked out of
  scope explicitly rather than left as an unresolved requirement. Agreed — an
  undecided requirement and a deliberately deferred one look identical in a
  document and are not the same thing.
- **The onset wording.** The review is right that removing the promise from the
  lead reads better than making it and qualifying it immediately. That is a
  product decision about the claim, so it stays with Gary; the current text is at
  least accurate, which it was not before round 2.
- **The M2 gate, capacity floor, and real-workload evidence** all remain as
  characterised.

---

## 5. Where sign-off stands

Round 3's two implementation items are closed. Six items remain, unchanged from
the review's own table:

| | | |
|---|---|---|
| **D-1** | Implement the transaction-safe analysis boundary | engineering |
| **D-2** | Per committed transaction, or per fixed duration | decision, then small work |
| **D-3** | May a benign pattern silence destruction, or override a declared ceiling | decision |
| **D-5** | Does `observation_with_gap` reach the platform, or is it explicitly out of scope | decision |
| **D-6** | Meet the M2 gate or replace it honestly | decision |
| **D-7** | Derive source identity, reject mixed-source input | engineering |

Plus, from this round: make the corpus configuration-aware so the declared limit
is exercised where discrimination is actually measured.

---

## 6. What a fourth round would be most useful on

1. **Whether the revocation is now complete.** Three sites were found by fixing
   the first; that pattern suggests looking for a fourth rather than assuming
   there isn't one. The invariant to reason from is the review's own: *refill
   evidence must not survive the destruction that removed it.*
2. **The rest of `internal/features`.** Both round-2 and round-3 defects were
   here, in the same shape — monotonic state that only ever accumulated. Where
   else does this file remember something it should be able to forget?
3. **The benign half.** Three rounds have all pushed on false negatives. The
   suppressors have now been tightened three times, and nothing has re-examined
   whether any of that tightening costs a false positive the corpus cannot see.
   `ben-14` is already an accepted one.

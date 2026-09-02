# Response — critical review of PRs #209–#214

Three critical findings. All three are accepted, all three were reproduced
with a test before the fix, and all three land in one PR (#215) with the
reproduction as the regression test. Nothing else in the review is contested.

## 1. A coverage gap had one id per source and no time — accepted, with one deviation

**Reproduced.** `TestCoverageGapsAreDistinctTimedObservations`: a missing
`slot-a` and a lost `slot-b` on source `db` produced one `finding_id`, and the
signal carried no time.

**Fixed.** A gap is now one *observation*: `rules.Coverage{slot, reason,
observed_at, last_acknowledged}` on the finding and on the signal, and all four
are hashed into the identity. `observed_at` is explicit and `commit_time` stays
empty — a gap has no commit. `last_acknowledged` is the slot's confirmed-flush
position, printed as PostgreSQL prints one; empty for a vanished slot, whose
position went with it. Pinned: lost and missing differ, slots differ, times
differ, positions differ, and the same observation is stable.

**The deviation, deliberately.** The review asked for *episodes*: one stable id
across a continuing gap, a new id after recovery followed by recurrence. That
needs the connector to remember what its previous look saw — state across
runs, a persistence, a small state machine — for one signal. It is not built.
Each look is its own event with its own time; a continuing gap polled hourly
produces one event per look, and grouping those into an episode is the
platform's correlation. That is the same contract every other Quell finding
already has — one per run, correlated downstream — rather than a second one
for gaps. Recovery and recurrence are therefore not pinned, because there is
no episode to recover. If the platform turns out to need the episode id from
Quell rather than deriving it, that is the trigger to build it.

## 2. `window_closed_by` was dropped at the seam — accepted

**Reproduced.** `TestTheWindowRuleReachesThePlatform`: a HIGH finding closed
by `idle 2s` reached the signal with no window.

**Fixed.** `Signal.WindowClosedBy`, copied in `FromFinding`; both values
tested through the translation.

## 3. `RulesetVersion` stayed at 4 — accepted

4 → 5, with the entry in the version history in the same style as the earlier
misses, which it joins. `FeatureVersion` stays 4: no feature computation
changed. Every finding id changes across the boundary, as it should;
`demo-validate` compares ids across the two paths on one version and still
passes.

## What this PR does not do

- No episode tracking for gaps (above).
- No change to the INFO severity or the demo board — product choices, as the
  review says.

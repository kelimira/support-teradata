# Response — critical follow-up review of PR #216

Two critical findings, both accepted in full, fixed in #217, each reproduced
first and kept as the regression. Both were reproduced through the serialized
signal, as the review did.

## 1. `last_accepted` had no lineage — accepted

A position is meaningful only within one lineage, which is why transaction
identity is (source, lineage, position), and the coverage record published
the position alone. `Coverage.Lineage` is now populated from the same argument
`Ledger.Accepted` was asked with, carried through the signal, and hashed into
the identity. Pinned: two lineages with the same source, slot, time and raw
position produce two records and two ids, and the wire carries `"lineage"`.

## 2. The headline still made the server-based claims — accepted

`Finding.Explanation` came from `retentionLine`, which has no ledger, so the
signal carried a check saying *the ledger holds evidence through 0/200* beside
a headline saying the discarded range *was never read*. Now the check and the
explanation are both built from the one `Coverage` record (`gapDetail`,
`gapExplanation`): source, lineage, `last_accepted`, `server_confirmed` when
present, and *what committed after that is unknown*. The terminal prints the
finding's own sentence for a gap, so terminal and signal cannot disagree.
`retentionLine`'s gap branches remain as the ledger-less fallback and now
claim no boundary and say nothing about what was read; a test pins that they
contain neither "never read" nor a position.

## Versioning

`RulesetVersion` 6 → 7, history entry added. `FeatureVersion` stays 4.

## Not changed

Observation-per-look, INFO severity, and the demo — as before.

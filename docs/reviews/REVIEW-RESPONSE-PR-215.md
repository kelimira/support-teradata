# Response — critical follow-up review of PR #215

One critical finding, accepted in full. Reproduced with a test before the fix,
fixed in #216, the reproduction kept as the regression.

## The gap published the server's position as Quell's boundary — accepted

**The review is right, and the reason is the design.** Quell writes its ledger
*before* it acknowledges, so PostgreSQL's `confirmed_flush_lsn` can trail what
Quell durably holds — that is the state the ledger exists to allow — and a
vanished slot takes the server's position with it while the ledger keeps
Quell's. #215 published the server's position as "nothing after it was
observed", which is false in exactly the first state and absent in the second.

**Reproduced.** `TestTheGapBoundaryIsWhatTheLedgerHoldsNotWhatTheServerConfirmed`:
ledger through `0/200`, server confirmed `0/100`, slot lost → the boundary read
`0/100`; slot missing → no boundary.

**Fixed, as the review specified.**

- The boundary is `Ledger.Accepted(source, lineage)` — the last position Quell
  durably holds — carried as `last_accepted` on both lost- and missing-slot
  signals. `quell-stream` requires a ledger, so it is always there to ask.
- The server's `confirmed_flush_lsn` is carried separately as
  `server_confirmed`, named as server state, and never used to claim what
  Quell observed.
- The check reads *"Quell holds evidence through 0/200, and what committed
  after it is unknown (the server had confirmed 0/100)"*. When the ledger
  holds nothing for the source it says *no boundary can be stated* rather
  than leaving a field empty to read as "from the start".
- Both positions are in the identity.
- `RulesetVersion` 5 → 6, with the entry in the version history.
- Pinned: lost with ledger ahead of server; missing with the ledger still
  knowing; empty ledger; and that the position really comes from a ledger
  file, with the wrong lineage reporting nothing.

## Not changed

Observation-per-look stays, as the review accepts, on the stated assumption
that the platform owns correlation.

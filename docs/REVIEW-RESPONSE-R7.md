# Response to the requirements review, round 7

Reviewing `QUELL-REQUIREMENTS-REVIEW-V7.md`, 2026-08-31. Critical only; the
minor findings are handled by removing the claims that carried them rather than
by patching them.

---

## 1. Critical: a boundary can erase a detection

This is the finding that matters, and it is new. Splitting on commit gaps,
`mix-02-gradual-onset` is a `finding [high]` as a whole scenario and produces
**nothing at all** once split — its largest window reaches 10.5% of a relation
against a 60% threshold.

A window contract has been discussed for four rounds as a latency and
false-positive decision. It is also a **detection** decision, and that direction
is worse: four extra alerts on a legitimate job is noise, a silenced attack is
the product failing at its one job.

Pinned, with the false-positive direction beside it, so any D-1 proposal has to
be tested against both.

**One correction to the review.** It reports `mix-01` and `mix-02` both going
silent and detection falling 8/11 → 6/11. Measured here, only `mix-02` goes
silent; `mix-01` still fires once, its largest window reaching **0.900**, not the
58.7% the review quotes. Detection falls **8/11 → 7/11**. The finding is
unaffected — one erased detection is the point — but the number is one scenario,
not two.

## 2. Critical: the test could not measure what it claimed

Accepted without reservation, and it is the more important half of this round.

`windowsByIdle` splits on gaps between **commit** times. Both production paths
close a window when nothing has **arrived** for `-idle` of local wall-clock time.
The repository already proved the difference and I did not look:
`TestStreamAcknowledgesWhatItAccepted` puts three envelopes ten seconds apart in
commit time through a one-second idle stream, delivered back to back, and they
stay in **one** runtime window.

The consequence is not that the test needs fixing. **The corpus carries no
delivery schedule, so runtime windowing cannot be established from it at all** —
no version of this test can measure shipped behaviour. So the claim is gone
rather than repaired: the test now says it measures a property of the rule under
a boundary, names what it cannot show, and cites the test that disproves the
equivalence.

That is also the honest answer to round 6's headline. *"At the shipped default,
one legitimate nightly ETL produces four HIGH findings per run"* overstated what
was measured. The supportable version is: **under a boundary of this shape, one
legitimate job produces four findings and one attack produces none.** Which is
sufficient for D-1 and does not need the stronger claim.

## 3. Minors: dropped, not patched

Per instruction, and because each was a claim the measurement could not carry:

| Finding | Resolution |
|---|---|
| The test does not pin either command's `-idle` default; changing production to 3s left it green | **Claim dropped.** The gap value is now documented as a probe. Pinning a flag default would assert a correspondence between commit gaps and arrival gaps that section 2 says does not hold — the test was wrong to imply it, not missing a feature |
| It counts rule findings and calls them alerts | **Word dropped.** "Alert" is D-5's to define; the test says findings |
| "Four per nightly run" should be "one per night across four nights" | **Corrected**, and the framing removed |
| `ben-14`'s accepted false positive multiplies 1 → 4 under splitting | **Dropped from the published expectation.** It is already an accepted false positive; that it gets louder is not a new fact worth a gate |
| Initial table size reused for later windows | **Left as is.** Recomputing changed no published number, and a policy decision does not rest on it |

Net: the test asserts two numbers instead of three, and no longer claims to
predict production.

---

## 4. Where this leaves sign-off

Unchanged, with D-1 now carrying a third requirement:

| | | |
|---|---|---|
| **D-1** | State across windows for refill **and** churn, **and** a boundary that does not erase detections | decision, then engineering |
| **D-2** | Per committed transaction, or per fixed duration | decision, then small work |
| **D-3** | What weak refill and uncertainty produce | decision |
| **D-5** | What the platform does with INFO and `observation_with_gap` | decision |
| **D-6** | Meet or replace M2, with a gate that names its boundary | decision |
| **D-7** | Derive source identity, reject mixed-source input | engineering |

There is also a design contradiction worth stating plainly, because it is the
root of this round rather than a consequence of it: **the design says commit time
governs windows and replay is deterministic, and the shipped windowing uses
arrival time.** Identical committed evidence can produce different findings
depending on delivery timing. That is not a bug to fix in `quell-stream`; it is
D-1 unresolved, showing up as an inconsistency between two documents and one
implementation.

# Response to the formal requirements review

Reviewing `QUELL-REQUIREMENTS-REVIEW.md`, 2026-08-30. Every finding was
independently reproduced against the source before it was accepted or disputed;
where reproduction changed the finding, the change is stated.

**Summary of the response.** Nothing in the review was rejected as wrong. Three
findings are worse than reported and are quoted below with the evidence. Five
defects that needed no product decision are fixed in this branch, each with a test
that was confirmed to fail against the unfixed code. The rest are decisions for
Gary and Greg, listed in §4 with what each one costs.

One correction to the review's framing, in §5.

---

## 1. Findings confirmed, and worse than reported

### M-01 — the coverage-gap report was also behind a cosmetic flag

The review found that `reportRetention` runs only after `stream` succeeds. That is
correct and now fixed. It missed the second gate: the call also sat **inside the
`if !*quiet` branch**, alongside the progress line.

`-quiet` exists to suppress commentary. A coverage gap is not commentary — it is
the statement that silence from this source is no longer evidence that nothing
happened. Putting it behind `-quiet` made the *scripted* deployment, the one with
no human watching, the only one that could not say it had gone blind.

Both gates are removed. `TestRetentionIsReportedWhenCaptureCannotStart` fails
against the unfixed code; the mutation was run and observed.

### M-03 — partial-coverage confidence is not untested, it is unreachable

The review says the test constructs a state `features.Compute` would not produce.
True, and the consequence is stronger than "untested". From
`internal/features/features.go:964`:

```go
return round(worst), resolved == len(destroyed), round(float64(resolved) / float64(len(destroyed)))
//                   ^ ProportionKnown         ^ ProportionCoverage
```

Both derive from the same two integers, so `ProportionKnown == true` **implies**
`ProportionCoverage == 1.0`. There is no third case. Therefore `confidence()`
returns 1 when a limit raises, 0 when coverage is partial, and 1 otherwise — it
can only ever return **1 or 0**. The documented contract, "the share of the
destruction we could judge", cannot produce a fractional value at all. It is a
boolean wearing a float, and the test that appears to cover the middle is the only
thing that made it look otherwise.

Not fixed here: which way to resolve it is a contract decision (§4).

### Documentation — the contradiction the review understated

The review notes that `README` promises signals and never silence while
`signal.FromFinding` suppresses some verdicts, naming `observation_with_gap`. The
full set is worse. Four verdicts emit nothing:

| verdict | why it matters |
|---|---|
| `suppressed` | literally the suppressor the README says does not exist |
| `below_threshold` | literally the threshold the README says does not exist |
| `no_destruction` | correct — no deletion, no signal |
| `observation_with_gap` | destruction seen *through a known coverage gap* |

The last is the serious one, because it is the exact case PR #188 was written to
make visible, dropped on the way to the platform.

This is also a decision-log failure, not only a prose failure: the README records
"Quell emits signals, never silence; no thresholds and no suppression" as a
decision owned by Gary on 2026-08-21, which PR #187 reversed on 2026-08-30 without
touching the log. Corrected by adding a superseding entry rather than editing the
original, and by marking the owner as open.

---

## 2. Fixed in this branch

Each was mutation-tested: the fix was reverted, the test observed to fail, the fix
restored. Compile failures were not counted as kills — one candidate mutation was
discarded for exactly that reason.

| Review ref | Fix | Test that kills the mutation |
|---|---|---|
| M-01 | Retention is consulted on the capture-failure path, before exiting | `TestRetentionIsReportedWhenCaptureCannotStart` |
| M-01 | `-quiet` suppresses progress only, not the coverage statement | `TestQuietDoesNotSuppressTheRetentionStatementWhenCaptureFails` |
| M-02 | A run that emits no signal removes a stale one at the destination | `TestAQuietRunDoesNotLeaveThePreviousSignalStanding` |
| §9 | `-signal` is now tested at the command, not only in `internal/signal` | `TestSignalFlagWritesTheSignal` |
| M-05 | `-max-transaction-bytes` exposes the reader ceiling `quell-stream` can already exceed | `TestTheTransactionSizeCeilingIsReachable` |
| §7 | Four false statements corrected: "no production code yet", "rules in YAML", "SQLite ledger", "never emits silence" | `make check` doc gates |

### A surviving mutation in our own new test, stated rather than hidden

`TestQuietDoesNotSuppressTheRetentionStatementWhenCaptureFails` does **not** kill
the mutation that moves the success-path `reportRetention` back inside the
`!*quiet` branch. With an unreachable DSN the failure-path call prints the line
anyway, so the test passes for the wrong reason. Killing it requires a run where
capture succeeds, which requires a live PostgreSQL, and there is no seam to inject
a connection into the built binary. The test name was narrowed to say so and the
limitation is written above the function. The success-path `-quiet` behaviour is
currently asserted by reading the code, not by running it.

### One defect the review did not reach, found while closing it

`TestCancellationReturnsExactlyWhatTheLedgerHolds` failed CI on this branch at
iteration 5, and on a rerun of the *identical commit* at iteration 10. Its own
header says:

> TWENTY ITERATIONS, because the first version of this test passed locally and
> failed in CI. It was asserting a timing rather than a property.

It still was. `stream()` reports an empty capture as an error by design
(`cmd/quell-stream/main.go:262`), and the test races a 1-5ms cancel against the
first `COMMIT`. On a loaded machine the cancel wins, which is a legitimate
outcome of the race and not a defect — but the test read it as one.

Fixed by tolerating that specific error and adding the positive control the
tolerance requires: if no iteration captures anything, the ledger-consistency
check never ran and the test fails loudly. Verified by forcing every iteration
to cancel instantly and observing the control fire.

This is the same defect class the review was hunting, in a test that had already
been corrected once for it. Twenty iterations narrowed the window; it took a
slower runner to reopen it.

---

## 3. Confirmed and accepted without change

- **B-01, B-02, M-04, M-06** — confirmed as described. Each needs a decision
  rather than a patch; see §4.
- **B-03** — confirmed. The floor constant is `measuredTruePositives = 6`, so the
  review's figure is right. A stale comment beside it narrates a lowering to 5
  that the constant does not reflect; that comment is now wrong and is on the fix
  list.
- **§10 recomputation** — every figure the review recomputed matches, including
  the correction that `internal/ledger`'s nested `ledgertest` package adds 586
  lines the brief's direct-directory count omitted.

---

## 4. Decisions this review forces, with what each costs

These are for Gary and Greg. They are listed with the cost of the smallest honest
option, not with a recommendation dressed as a finding.

| # | Decision | Smallest honest option | Cost |
|---|---|---|---|
| D-1 | **The window.** What closes an analysis window? | Fixed commit-time window that never splits a transaction; analysis runs while capture continues | Real work — this is the one genuine redesign in the list |
| D-2 | **The limit's unit.** Per committed transaction, or per fixed duration? | Per committed transaction: the envelope already exists, and it is the sentence a customer can actually write | Small, once D-1 is settled |
| D-3 | **Does a customer's declared ceiling outrank refill and churn?** | State it explicitly either way; today refill silently wins | Small |
| D-4 | **`confidence`.** Make it real, or make the contract honest? | Say it is "1 when a declared limit decided it, else 1 or 0 by whether coverage is complete" — which is what it does | Documentation only |
| D-5 | **Does `observation_with_gap` emit a signal?** | Yes. A gap that reaches the CLI and not the platform is the failure mode Quell exists to prevent | Small |
| D-6 | **The M2 gate.** Meet it, or replace it? | Replace it with the measured result plus a ratchet, and stop describing the MVP as complete against the old gate | Documentation, plus honesty about status |
| D-7 | **`-source`.** Derive from evidence and refuse mixed input? | Derive; keep the flag as an assertion that must match | Small |

D-1 and D-6 are the two that decide whether "monitoring MVP" is a claim we can
make. The others are cheap once those are settled.

---

## 5. One correction to the review's framing

The review's baseline (§3) narrows Quell to "report a potential bulk-deletion event
promptly when a customer-declared per-table limit is crossed", and then judges
several items against a product standard.

Quell is **design work with a reference implementation**, not a product. Elastio's
team productizes it. That distinction is stated in `CLAUDE.md` and it changes the
disposition of three items — not their existence:

- **M-05, capacity floor**: a declared minimum supported transaction size is
  right; enterprise load engineering is not ours.
- **M-06, real-workload validation**: correct that the 20 captures cannot be
  reproduced from the bundle, and we should stop citing them as evidence of a
  false-positive rate. Producing that rate needs a design partner's data, which is
  Elastio's to supply.
- **B-03, the gate**: the fix is to state the measured result honestly, not to
  hold the MVP open until a research-grade detector passes.

This does not soften B-01 or B-02. A monitor that cannot bound its own window is
not a design that Elastio can productize either — it is an unfinished design, and
the review is right that it blocks sign-off.

---

## 6. What a second review round would be most useful on

1. **D-1.** Is a fixed commit-time window that never splits a transaction
   sufficient, or does bounded live analysis need something else? This is the one
   decision with real engineering behind it.
2. **The five fixes in §2.** They are small and were written quickly under a
   review's pressure, which is exactly when a defect gets introduced. In
   particular: is removing a stale signal file at the destination right, or does
   an append-only event log serve the consumer better?
3. **Anything in the 15k lines the first round did not reach.** The first review
   concentrated on the product boundary and found real defects there. The
   packages it praised — `evidence`, `ledger`, `pipeline`, `pgoutput` — were
   assessed as strong but not attacked. `internal/features` (1201 lines) carries
   most of the arithmetic and was not examined closely; the `proportion` result in
   §1 above suggests it rewards attention.
4. **The invariants as a target.** Nine are listed in the brief. Reasoning from
   the contract toward the code is the direction that found the `proportion`
   defect, and it is the opposite of how the code was written.

# Response — critical follow-up review of PR #217

One finding: with `-attempts 0` the coverage reporter runs only after the
stream ends, so a lost or missing slot retried without end produces no gap
signal while the outage is active. **Reproduction accepted. Design declined,
by agreement; the responsibility is delegated to the platform and documented.**

## Why delegated rather than built

A lost slot is one way a source goes silent. A dead process, a rebooted host
and a partition are others, and no reporter inside the process can speak from
any of them. The one thing that catches every cause of silence is the platform
expecting each source to speak — a liveness expectation per source — and that
is Elastio's. The in-lifecycle reporter would fix one cause at the wrong
layer. Separately, the reference deployment runs `quell-stream` per window,
where every exit reports; `-attempts 0` is documented in the flag help and a
package comment, not as a recommended mode, and is now documented as the
combination that cannot report.

## What was done (documentation only)

- `design/integration.md` §12.2.1: when the gap is reported, the Quell /
  Elastio split as the reviewer drew it, the platform's liveness
  requirement, and the deferral with its trigger.
- `NEXT.md`: a "Deferred, with a trigger" section carrying the reviewer's
  required design verbatim — emit before backoff, keep doing so with
  `-attempts 0`, clear on reconnect, preserve state when retention cannot be
  observed, three pinned cases — and the cheaper first steps.
- `MVP-REQUIREMENTS.md`, questions for Greg: the liveness expectation is now a
  question that needs his yes, because the delegation is an assumption until
  he confirms it.
- `-attempts` flag help says what `0` costs.

The trigger for building it: a customer running `quell-stream` as a single
long-lived process.

## Addendum (#219)

The limitation is also said on the terminal, once per run of failures, at the
first failed connection when a retry is coming: no gap signal is written while
reconnecting, and Elastio's liveness expectation is what notices the silence.

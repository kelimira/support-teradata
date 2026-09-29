# Quell — MVP workspace

Live database threat detection for PostgreSQL, focused on one thing: **destructive
change made through a running database, and the transaction where it began.**

> **Onset is not delivered.** Two estimators were built and both failed their own
> harness: the naive one is spurious on 11 of 15 graded scenarios, the threshold one
> is late. Neither is wired into a finding, and `rules.Observed` says so in the
> output — it reports where destruction was *seen*, not where it began. The sentence
> above is the ambition; the recovery boundary is M4 and it is not built. Keeping,
> softening or dropping the claim is a product decision, not an engineering one.


`github.com/elastio/database-monitoring-agent` · reference implementation · ~15k lines of Go

## What this is, in one sentence

> For one PostgreSQL database, produce a defensible record of every large deletion
> — how many rows, which tables, what proportion of each table, when it began, and
> whether it matches that database's known-legitimate bulk patterns.

It is a **recorder with a discriminator**, not a detector. Every bulk deletion gets
a record; only some get a finding. That distinction is load-bearing — the recovery
boundary must exist whether or not detection fires, because the boundary is what
the recovery side consumes.

## What we owe Elastio, and what we do not

Quell is **design work with a reference implementation that proves it**. Elastio's
product team productizes it. That boundary decides what "done" means for every
piece of work here:

- **The design must be complete enough to build from** — interfaces, contracts, the
  correlation model, what a signal carries, where logic lives. Specify it even where
  we do not implement it.
- **The implementation must be complete enough to prove the design works** — and no
  more. One detector that demonstrably discriminates beats nine that are asserted.
- **Scaling, hardening, throughput, HA and operational polish are theirs.** Do not
  spend a day on something whose only argument is "a product would need it".

**Budget the caveats.** Greg is the product owner, not an engineer, and every
technical caveat costs him some confidence in the idea. A review that is correct
comment-by-comment can still be wrong in aggregate: twelve true qualifications read
as "this design is shaky", which is neither the message nor accurate. Raise what
changes a decision; let the rest live in our own documents. **The questions we put in
front of him should be product questions — positioning, scope, what a customer will
tolerate — not implementation ones.** If a finding only matters to whoever writes the
code, write it down here and do not spend his attention on it.

The failure mode runs both ways, and both are easy. Cutting a *design* requirement
because our MVP will not implement it hands them an incomplete spec — this happened
on 2026-08-28, when FR-5 (correlation and scoring) was dropped from the requirements
because one detector composes with nothing. Building a *product* feature because the
design mentions it spends time on work they will redo. When the two pull apart:
**specify fully, implement minimally.**

## Why this scope and not a broader one

| Evidence | Source |
|---|---|
| "Sudden drops in row or table counts" is the **first** signal a funded competitor lists for database ransomware detection | Eon, 2026 |
| Elastio's own scanning does **not** detect a large table deletion | Confirmed by the product owner, 2026-08-18 |
| The write-ahead log counts the committed row-level `DELETE` changes it carries **exactly** — no model, no heuristic, no entropy guess. It does not carry a removed-row count for `TRUNCATE`, a table size for proportion, or destructive DDL | PostgreSQL logical replication protocol |

A validated signal, a confirmed coverage gap, and telemetry that proves it exactly.
Do not widen the claim without new evidence of the same quality.

## Documents

| Doc | What it carries |
|---|---|
| [`docs/MVP-DESIGN.md`](docs/MVP-DESIGN.md) | The design and the reasoning. Source of truth; §6 indexes the per-stage documents under [`docs/design/`](docs/design). |
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) | The picture, stage contracts, seams, concurrency. |
| `README.md` | Earlier proposal draft. Superseded by the two above where they disagree. |

Business positioning, the Elastio pitch, and the solution brief live outside this
repo. **This repo is engineering.**

## Invariants — never violate these

Each one is either unrecoverable if retrofitted, or was a defect in the prototype.

1. **Commit time governs ordering and windows. Never `time.Now()`.** If a commit
   timestamp is available, nothing downstream may read a clock.
2. **Unknown actor stays null.** Never backfill with the replication account.
3. **`logical_id` is stable** across serialization, restart and replay. Duplicate
   physical delivery is expected; duplicate logical evidence is a defect.
4. **Acknowledge only after durable acceptance.** WAL feedback, transport
   acknowledgement and checkpoints all derive from ledger acceptance, never from
   receipt.
5. **Single writer per source.** Parallelism across sources, never within one.
   Commit order is what makes the boundary meaningful and replay deterministic.
6. **Evidence is never silently dropped.** No bounded buffer may evict a record
   without an explicit, surfaced error.
7. **A suppressed finding still explains itself.** A discriminator that suppresses
   keeps the observation and the reason. An unexplained suppressor cannot be
   reviewed or corrected.
8. **A row count without a denominator is not a signal.** Proportion of table is the
   primary feature.
9. **A scenario cannot destroy rows a relation does not hold.** The corpus
   generator refuses one that tries, counting keys rather than totals so a reseed
   spends the rows it inserted. `mix-02-gradual-onset` deleted 1,334 rows from a
   400-row table for as long as it did because `proportion` clamps at 1: the
   impossibility showed up as a perfectly ordinary total loss (#59).
10. **A row can only be deleted once.** Invariant 9 one level down, and it needs
   its own check: three scenarios stayed well inside their declared size while
   deleting the same key repeatedly — `ben-09` 131 of 860, `mal-03` 57 of 228,
   `mix-01` 26 of 580 (#67). The rule is **not** "a key never repeats". A key must
   be *live* when it is deleted: in the declared population and not yet taken, or
   inserted since. `ben-14-test-data-reseed` deletes the same rows four cycles
   deep and is legitimate; the reseed between the cycles is what makes it so. The
   generator draws against the same predicate the check enforces, so the two
   cannot disagree.
11. **The agent never stores a row's contents.** Its ledger holds keys and
   counts (`internal/minimize`). Content analysis is the one exception, and it
   is bounded on every side: opted into, sampled in memory before minimising,
   written only to task-local scratch for the encryption detector, removed once
   it answers, and the command refuses a scratch directory inside the ledger's.
   Only the verdict leaves the agent. A change that puts a value in the ledger,
   on EFS, in a log line or on the wire is a customer-data defect, not a
   refactor (`docs/design/agent.md`, "Content analysis").

## Design principle: simplest thing that can evolve

**Build the seam. Put the simplest possible implementation behind it.**

- Two commands, and that IS the topology: `quell-stream` owns the replication
  slot and acknowledges a position only after its ledger is durable; `quell`
  judges what a ledger holds. (Specified as one process; split so that the
  acknowledge-after-durable rule lives in one small program that does nothing
  else.) `quell-agent` is the two joined for a customer host that reports to a
  server, under a stricter rule: the slot follows what the SERVER has accepted
  a window for, never the local ledger alone. See `docs/design/agent.md`.
- Redis only as the seam to the platform: `quell-publish` puts the capture
  ledger on Redis Streams in the platform's own format and `quell -bus` consumes
  it. Nothing inside Quell needs the bus; the demo runs both paths so the bus
  path is proven against the direct one.
- Append-only NDJSON ledger, single file, fsynced before acceptance returns.
  Behind `Ledger`. (Was specified as SQLite; NDJSON was chosen because the
  durability order is easier to prove and replay stays byte-stable.)
- Rules are Go, not YAML. The sibling projects use YAML because their rules are
  authored by people who do not build the binary; Quell's are authored by whoever
  builds it, and a rule here needs types, not a schema.
- No UI of our own. JSON plus a CLI report -- and, for the demo, dbwatch's own
  dashboard served unmodified by `cmd/quell-ui`. Borrowing a page is not the
  same as building one, and the moment it needs a feature that page does not
  have, that is a decision rather than a patch.

Two rules keep it honest:

- A seam with one implementation is fine. **A seam with zero implementations is
  speculation** — do not add an interface for a thing that does not exist.
- **If removing a component does not fail a test, remove the component.**

See `docs/MVP-DESIGN.md` §2 for the full seam table and when each thing returns.

## Definition of done

A change is not complete until all four are true. This is not aspirational — it is
the bar, and "we can add tests later" has never once been followed by later.

1. **Documentation updated in the same commit.** If behaviour, a contract, or an
   invariant changed, the document describing it changed too — `docs/MVP-DESIGN.md`
   for design decisions, `docs/ARCHITECTURE.md` for stage contracts and seams, this
   file for working agreements, `README.md` for scope and the decision log.
2. **Sufficient tests.** Happy path, edge cases, error conditions. For a rule or a
   discriminator that means a positive fixture *and* a negative fixture. No
   exceptions.
3. **All existing tests pass** — not just the new ones. `make test` and `make corpus`
   both green.
4. **Testability gate honoured.** If something genuinely cannot be tested, say so
   explicitly and label it "manual verification required" rather than implying
   coverage. Never ship an untestable surface silently, and never claim a test
   surface that does not exist.

"I ran it manually" is not evidence. "It is obvious from the code" is not evidence.
"Tests would be too hard here" means the design is wrong or the scope is.

We are building a foundation for a product, not a demo. The prototype this replaces
had 1,682 lines of test against 9,507 lines of non-test code, with **zero** tests on capture,
transport, persistence or configuration — the exact layers that had to be right. That
is the specific failure this section exists to prevent.

Both figures re-measured 2026-08-23 with `wc -l` over the prototype tree. The
line count said "11,189 lines of code" and 11,189 is test PLUS non-test — 9,507
of it is non-test, which is the number the comparison wants. Quell is at 18,863
test lines against 14,923 non-test, a ratio of 1.26 : 1 against the prototype's
0.18 : 1. A figure quoted for a year is worth re-deriving before it is quoted
again.

**And then it decayed inside a day.** Those Quell figures were correct at
`6be8f54` and wrong four commits later: 19,122 / 14,953, a ratio of 1.28. A
companion figure — "474 distinct tests" — was correct eight commits back, so the
two were quoted together as one snapshot of a tree that never existed. `go test
-list` says 479. **Any figure about this repository must carry the commit it was
measured at**, because the half-life is hours, not months.

**And the detector count went the other way: 25 was right, and a re-count made
it 24.** The grep was `^type [A-Za-z]+Detector struct`, which misses
`ApplicationBehaviorProfiler` — a detector that is not named one. Three
independent counts agree on 25, including the prototype's own
`// Initialize all 25 detectors`.

So the rule is two-sided, and both sides bit within a day. A stale figure decays;
a fresh one can be measured wrongly. **Re-deriving is only worth anything if the
derivation is checked too** — a confident re-count is exactly as wrong as a stale
quote and considerably harder to doubt, because it arrives with the authority of
having just been taken.

## Test layers

| Layer | From | Covers |
|---|---|---|
| **Unit** | M1 | Stage logic in isolation |
| **Property** | M1 | Envelope and ledger invariants under random duplication, reordering, restart |
| **Corpus replay** | M1 | End-to-end detection behaviour, positive and negative together |
| **Ablation** | M2 | Proves the discriminator is doing the work, not a threshold accident |
| **Integration** | M3 | Real PostgreSQL, real replication slot |
| **Fault injection** | M3 | Kill points, recovery, no loss or logical duplication |
| **Operational** | M3 | Slot retention, failover, large-transaction rollback, backpressure |
| **Performance** | M3 | Throughput and detection latency under adversarial load |
| **UI** | Now | Playwright, scripted, `make ui-test`. **Not in CI** -- the page is not vendored (#148) |

## Testing

**The fitness function:** replay the same fixtures with the same ruleset and get a
byte-identical finding. One constraint, and it forces clock injection, the state
interface, stable identifiers and versioned rules.

Non-negotiable practices (`docs/design/testing.md` §8.2):

- **Paired positive and negative for every scenario.** A corpus of attacks alone
  measures recall and says nothing about the half that decides usability.
- **Expectations key on `(scenario_id, kind)`**, never on line or offset.
- **Ablation on every run.** Corpus with each discriminator disabled, then enabled.
  Identical results mean the discriminator is not doing the work.
- **An absent negative case states why** (`no_negative: <reason>`).
- **The benign half should be captured, not authored.** Point the collector at any
  real PostgreSQL for a week. The acceptance bar is *zero high-severity findings
  across a captured benign week*, not *zero findings on eleven fixtures*.

Also required before a design partner: property tests over the ledger invariants,
a fault-injection matrix, `-race` on shared state, and the operational tests —
slot-retention safety, failover, large-transaction rollback, burst backpressure.

### `go test` can serve a stale pass to a command that execs its own binary

`cmd/quell`'s suite drives a compiled binary, because the exit status, the
stdout/stderr split and the refusals are not observable from inside the process.
The toolchain does not see that dependency. Measured on go1.26.2 from a cleared
cache: edit `cmd/quell/main.go` so the suite genuinely fails, and
`go test ./cmd/quell` still answers `ok  (cached)`, while `go test -count=1`
fails on the same tree. A *syntax* error is caught, so the package is compiled —
it is the cached result that is served for a binary that no longer matches.
`make test` runs plain `go test ./...`, so the consequence is a gate reporting
green on a command it never ran.

The repair belongs in the test rather than the Makefile: one test reads the
package's own non-test `.go` sources, and `go test` hashes the files a test
process opens into the cache key. **It has to be a test, not part of `TestMain`**
— the recorder is installed by `testing.M.Run`, so anything read before it,
including `TestMain`'s own build step, is invisible. That was the first attempt
and it changed nothing.

Any future `cmd/…` suite that execs its own binary needs the same few lines, with
its own positive control on the file count. A check that never runs is
indistinguishable from a check that passes.

### Performance testing

Not premature optimization — the *harness* should exist as soon as the live path
does, at M3. Four rules:

- **The metric is p99 detection latency under burst, not steady-state throughput.**
  The burst is the attack. A system that keeps up at average load and falls behind
  during a mass deletion is blind at exactly the moment it matters.
- **Load shape must be adversarial**: a step function, not a uniform rate.
- **Record and version the baseline.** A performance number without a stored
  baseline is not a measurement, and a regression nobody can see is a regression
  nobody fixes.
- **Never run a performance suite alongside another heavy suite.** Contention
  produces phantom regressions that cost a day to chase.

Targets come from the first design partner's actual write rate, not from a number
we invented.

### UI testing, and the demo

There is a UI: `cmd/quell-ui` serves dbwatch's own dashboard, and it is what the
demo puts in front of an audience. So this section is no longer conditional.

**Any change to something the demo goes through must be verified in a browser
before it is called done.** Not the pipeline alone, not the API alone — the board.
"The demo path" is wider than it looks: the connector, the ledger, the features,
the rules, the wording of a finding, `quell -json`, `quell-ui`, `scripts/demo.sh`.
A change to any of them can leave every test green and the board wrong.

```bash
make demo-check     # demo-validate + ui-test
```

Those two halves catch different failures and neither substitutes for the other:

| | drives | would catch | would miss |
|---|---|---|---|
| `demo-validate` | the real pipeline against a real database, both paths | a connector that stopped producing findings | a page polling the wrong host — the API is fine |
| `ui-test` | a real browser, against posted fixtures | a board that renders "Disconnected" over an empty list | a demo that no longer produces the finding to post |

**Neither one runs the demo end to end into the browser.** That is still a manual
step, and it is the one that catches "the pipeline works, the page works, and the
board is empty anyway":

```bash
go run ./cmd/quell-ui &
bash scripts/demo.sh --auto --ui http://localhost:8000
# then open http://localhost:8000 and LOOK at it
```

Look for what the audience sees, not what the JSON says: beat 2 is not raised as
HIGH, beat 3 is, the incident opens on the recovery point, Signals shows the
rejected benign patterns *with their reasons*, and the actor field is blank
rather than backfilled.

The rest of the rules:

- **A real browser, via Playwright, before complete.** A passing build and green
  unit tests prove the code is well-formed. They do not prove it renders, lays
  out, or responds.
- Snapshot plus screenshot is the minimum. Click-through is required when the
  change touches behaviour.
- Scripts live in this repo. Ad-hoc manual clicking is not a test — but it is
  also not *nothing*, and for the end-to-end demo it is currently all we have.
  Say which one you did.
- **If it cannot be verified, clear the blocker before declaring done.** Auth-gated
  page, missing fixtures, sandbox restriction — resolve the verification path or
  say explicitly that it is blocked. *Verified* and *honestly blocked* are the only
  two valid end states.

**The dashboard test does not run in CI, and for a long time it claimed to.** The
page is dbwatch's file and is deliberately not vendored, so the nightly has no
copy to drive a browser against. That job reported `Dashboard UI: success` on
every run without ever starting a browser, because it gated its steps and a job
whose steps all skip still completes green (#148). It is now gated at the *job*
level, so it shows as **skipped** — grey, claiming nothing. Until the page is
available to CI, `make demo-check` on this machine is the only real gate, which
is exactly why the rule above is a rule and not a suggestion.

**Slot-retention safety is the one that gets the product uninstalled if wrong.** A
stuck replication slot retains write-ahead log until the customer's `pg_wal` volume
fills and their primary goes down. Bounded retention with a fail-safe that goes
blind loudly rather than taking down the database.

## Command surface

```bash
make build          # compile all packages
make test           # go vet + go test
make test-race      # race detector
make fixtures       # regenerate golden envelope fixtures, then show the diff
make corpus         # replay the behavioural corpus and print the result
make corpus-gen     # regenerate testdata/corpus, then show the diff
make separation     # feature table per scenario, and whether the risky pairs differ
make boundary       # how far each estimator misses the transaction where an attack began
make check-docs     # self-test the checkers, then scan the tree
make check          # everything CI runs
```

`make fixtures` regenerates `testdata/envelopes/`. Golden fixtures are generated
rather than hand-typed so their bytes are canonical by construction. **Review that
diff carefully** — a change there is a change to the wire format, and every stored
record downstream depends on it.

`scripts/check-text.py` rejects hidden and bidirectional characters; a zero-width
space copied out of a PDF reached a draft during authoring, which is why it
exists. `scripts/check-links.py` verifies relative links resolve. Both take
`--self-test`, which proves the detector fires on known-bad input before it is
trusted on real input.

`make corpus` output is deterministic — the same fixtures always produce the same bytes, which is what makes it usable as a regression artifact. `make corpus-ablate` arrives with M2.

## Workflow

Issue, branch, pull request, green, merge. In that order, every time.

1. **File an issue** describing the problem and its acceptance criteria. Work that
   is not worth an issue is usually not worth doing separately from work that is.
2. **Branch** from `main`. Name it for the work: `ci/…`, `feat/…`, `fix/…`, `docs/…`.
3. **Open a pull request** referencing the issue. The pull request body states what
   changed and what was verified.
4. **Wait for CI to be green.** Not "the tests I ran locally" — the checks on the
   pull request.
5. **Merge**, squash, and delete the branch.

Nothing lands on `main` without a green pull request. This is not ceremony: it is
what makes the definition of done mechanically true rather than a matter of memory.

### What CI actually verifies

Stated explicitly, because a green check whose scope is unstated invites the reader
to assume the largest possible one:

| Job | Verifies today | Becomes at M1 |
|---|---|---|
| **Documentation** | Checkers self-test, no hidden characters, no broken relative links | Unchanged |
| **Build and test** | Only that no Go sources exist outside a module — **not yet a test gate** | `go vet`, `go test`, `go test -race` |

The code job carries a **negative control**: it fails, rather than skips, if Go
sources exist without a module, or if a module exists with no test files. A job
that skips silently reports success for work it never inspected, and that failure
mode has cost us elsewhere — a gate that ran green for weeks while comparing
nothing, and a freshness check that passed on a stale artifact because nobody ran
the check that asked the right question.

When adding a check, add the seeded-violation proof with it. A check that has never
been observed to fail is an assumption.

## Conventions

- **Go**, minimal dependencies, standard library first, single-binary distribution.
  Same idiom as the sibling projects: no frameworks, YAML for config and rules.
  **One dependency, deliberately**: `github.com/jackc/pgx/v5` for the replication
  connection, because the alternative was implementing SCRAM-SHA-256 by hand.
  `pgconn` and `pgproto3` only; the higher-level pgx API is not used, and neither
  is `pglogrepl` — it ships a second, laxer pgoutput decoder alongside ours. See
  [`docs/design/evidence.md`](docs/design/evidence.md), "The live transport".
  Taking it sets the module's minimum Go to 1.25.
- **Every rule ships with a positive and a negative fixture.** No exceptions.
- **Versioned everything**: envelope schema, feature set, ruleset. The version is
  stamped on every finding.
- Small commits, clear messages. See **Workflow** above — issue, branch, pull
  request, green, merge. This repository is shared with the product owner and will
  be shared more widely.
- Commit before idling. Work in progress that only exists on disk is work that can
  be lost.

## Relationship to the prototype

The Go prototype lives at `~/personal/greg/seqql/dbwatch-go` and is **reference, not
foundation**. It proved the end-to-end path works and it earned the conversation.
Its detection layer is INCONSISTENT rather than absent: of 25 detectors, three
ever fired in the demo and two of those fire on ordinary database activity by
construction.

Defects verified in it — do not reproduce any of these:

| Defect | Where |
|---|---|
| `pgoutput` payload passed to the **text** `test_decoding` parser regardless of configured plugin | `pkg/connectors/postgres.go:262` |
| Replication position advanced on **receipt**, fed back before evidence is durable | `postgres.go:259,214` |
| Transport acknowledged on channel hand-off, before detection or persistence | `pkg/bus/redis_streams.go:166` |
| Malformed messages never acknowledged and never reclaimed — permanent pending leak | `redis_streams.go:159` |
| `MaxLen` on the stream **silently evicts evidence** under burst | `redis_streams.go:75` |
| Window membership uses `time.Now()`; compound state ops are a pipeline, not a transaction | `pkg/detectors/rate_window.go` |
| `RowCount = 1` unconditionally — "50 rows" actually means 50 events | `postgres.go:171` |
| Correlation key carries no threat category, so unrelated signals inflate each other | `pkg/models/models.go:141` |
| `PayloadBytes` = whole WAL message, attributed to every row in it | `postgres.go:173` |

Reusable from it: the process/config shape, the incident model, and the demo
harness. Not reusable: the detectors, the scoring engine, the Redis state layer.

## What not to decide autonomously

These belong to Gary and the product owner, not to an implementation session:

- The product claim and what is in or out of scope.
- Anything customer-visible: naming, severity semantics, the wording of a finding.
- Compliance or regulatory mappings.
- Commercial boundaries, pricing, or what is community versus paid.
- Retention and redaction policy for customer data content.

If a design question touches one of these, present options with a recommendation
and stop. A capable agent left to choose will choose reasonably, and a reasonable
unreviewed choice on a customer-visible surface is worse than a wrong one, because
nobody notices.

## Maintaining this file

This file has a shelf life. It is written for the MVP phase, and parts of it will
become **wrong** rather than merely incomplete. Stale guidance is worse than none,
because it is followed.

**Update it when:**

| Trigger | What changes |
|---|---|
| A trap costs a session more than ~30 minutes | Write it down. Recording it always costs less than rediscovering it |
| The same convention is violated twice | Codify it, and add a mechanical check if one is possible. A rule nobody enforces is a rule nobody follows |
| A new invariant is discovered | Add it to the invariants list, together with the failure that motivated it |
| The planned command surface becomes real | Replace "planned" with what exists |
| Anything here becomes false | Fix it in the commit that made it false |
| A phase boundary is crossed | Review every section — see below |

**What to retire as the project matures:**

| Section | Retire when |
|---|---|
| Relationship to the prototype | Nobody reaches for the prototype as a reference any more |
| Planned command surface | The commands exist — then it is documentation, not a contract |
| The scope statement | Scope legitimately widens with evidence. Change the decision log in `README.md` first; this file follows |
| What not to decide autonomously | **Never.** This section grows rather than shrinks as more people touch the repo |

**At a phase boundary** — MVP to design partner, design partner to general
availability — ask three questions and answer them in writing:

1. What in here is now false?
2. What did we learn that is not written down?
3. What is still here only because it used to be true?

**Before this repository becomes public**, review `README.md`'s coverage-gap
statement, the decision log, and anything sourced to an internal conversation.
Those are appropriate in a private repository and are not appropriate in a public
one.

## GitHub

```bash
gh issue list -R elastio/database-monitoring-agent
gh pr create --title "..." --body "..."
```

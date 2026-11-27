# Quell

Live database threat detection for PostgreSQL.

> **Moved from `kelimira/quell` at `380911c537432307787b6192844685469658d0db`**
> (history and `agent-v*` tags carried over). The module path is now
> `github.com/elastio/database-monitoring-agent`; the agent image is published to
> `public.ecr.aws/elastio/elastio-database-monitoring-agent` (releases) and
> `public.ecr.aws/elastio-development/elastio-database-monitoring-agent` (`main`);
> the Fargate module lives in
> [`elastio/elastio-stack`](https://github.com/elastio/elastio-stack/tree/master/database-monitoring/terraform).
> Tracked in elastio/blue-stack#17072.

Quell watches a database's own record of committed changes and reports destructive
activity as it happens — what was destroyed, how much of it, and **the exact
transaction where the damage began**, so recovery is measured in seconds of lost
work rather than in whichever backup happened to run last.

> **Onset is not delivered.** Two estimators were built and both failed their own
> harness: the naive one is spurious on 11 of 15 graded scenarios, the threshold one
> is late. Neither is wired into a finding, and `rules.Observed` says so in the
> output — it reports where destruction was *seen*, not where it began. The sentence
> above is the ambition; the recovery boundary is M4 and it is not built. Keeping,
> softening or dropping the claim is a product decision, not an engineering one.


> **Status:** M1 met, M2 partly met, M3 on its last exit criterion. 35 packages,
> 27 corpus scenarios and 11 commands exist, and the connector streams from a live
> PostgreSQL. M3 asks for a passing fault matrix, no loss or logical duplication,
> and a slot-retention valve that fires: the first two hold — against a ledger
> that now survives the process, which is what they were previously being
> asserted without — and the valve is the one left. The coverage gap the scope
> rests on is measured rather than assumed (§1.1.1 of the design).
>
> The central claim — that bulk deletion can be separated from routine database
> work at an acceptable false-positive rate — has a **first answer, and it is
> encouraging rather than settled**: **eight of eleven malicious scenarios caught,
> one false positive across thirteen benign ones**. Both halves carry caveats
> worth reading before quoting them (§6.8). The corpus is authored and the
> threshold is fitted to it, so the false-positive rate is a statement about this
> corpus, not a prediction about production.
>
> The sixth detection and the one false positive arrived together in #65, and the
> trade was taken deliberately: measuring refill by IDENTITY rather than by
> counting rows recovered `mix-02`, a 95.8% destruction that ordinary insert
> traffic had been suppressing, and cost `ben-14-test-data-reseed`, a test-data
> reseed that the same row-counting coincidence had been excusing. The gained
> detection is a customer's table being emptied; the lost one is a reseed. The
> false positive is NAMED in `internal/rules/corpus_test.go` rather than counted,
> so a second one cannot hide behind it, and #131 carries the measure that would
> take it back.

## On-demand ED scans

The agent can discover tables and read a selected scope through a separate read-only SQL connection, using the same Elastio ED sidecar as replicated content. Scan-only deployments require no replication role, slot, or publication. Jobs use a consistent snapshot, bounded batches, configurable pauses, and a 15-minute maximum deadline. Resource limits, oversized cells, or incomplete classification produce an inconclusive result rather than a clean certificate. A deployment can discover additional databases on its configured server; explicit admin selection enables scan-only or replication monitoring according to the existing credentials. Selected databases have independent identities and ledgers, and share one on-demand SQL scan at a time.

**Teradata** is supported for the on-demand scan only (set `ELASTIO_DBMON_DATABASE_URL` to a `teradata://` URL, with `SCAN_ONLY` and `ON_DEMAND_ED`). Its reports are per table, not a snapshot, and live monitoring is not available. See [`docs/ON-DEMAND-ED.md`](docs/ON-DEMAND-ED.md#teradata).

See [deployment and scan limits](docs/ON-DEMAND-ED.md).

## The claim

> For one PostgreSQL database, produce a defensible record of every large deletion
> — how many rows, which tables, what proportion of each table, when it began, and
> whether it matches that database's known-legitimate bulk patterns.

Quell is a **recorder that emits signals**, not a detector and not a verdict
engine. A bulk deletion produces a signal carrying what was destroyed and every
attribute that might bear on whether it matters.

**This is narrower in the implementation than the sentence above once promised,
and the difference is not yet decided.** `signal.FromFinding` emits on `finding`
and `undecidable` only. Four verdicts produce no signal at all: `suppressed`,
`below_threshold`, `no_destruction`, and `observation_with_gap`. The first two are
exactly the threshold and the suppressor this section once said did not exist; the
last is destruction seen through a known coverage gap, which is the case where
silence is least safe. See the decision log.

That is deliberate. Quell runs as the detection stage inside a platform that
already has a scoring engine, suppression rules and incident folding, and it is
fused with attack events from the recovery side. Deciding what constitutes an
incident is that layer's job and it can see more than one signal at a time. Quell's
job is to make sure the incident, if there was one, is fully evidenced.

The discriminators — refill, quantisation, key shape — still run, and every check
state travels with the signal rather than collapsing into one weight. See
[`docs/design/integration.md`](docs/design/integration.md) §12.3.

**Annotating rather than gating is the proposed direction, not present
behaviour.** A refill that suppresses produces `VerdictSuppressed`, and
`signal.FromFinding` emits nothing for that verdict, so today the discriminator
still gates emission. Whether it should is D-3.

## Why this scope

The scope is narrow on purpose. Three independent pieces of evidence converge on it:

| Evidence | Source |
|---|---|
| "Sudden drops in row or table counts" is the **first** signal a competitor lists for detecting ransomware inside databases | Eon, 2026 (public) |
| Existing file-level scanning does **not** detect a large table deletion — the files stay valid and unencrypted, so there is nothing for a scanner to find | **Measured, 2026-08-20**: snapshots taken before and after a mass deletion were submitted to Elastio's own scan, which reported clean |
| The write-ahead log counts the committed row-level `DELETE` changes it carries **exactly** — no model, no heuristic, no entropy guess. It does not carry a removed-row count for `TRUNCATE`, a table size for proportion, or destructive DDL | PostgreSQL logical replication protocol |

A validated signal, a **measured** coverage gap, and telemetry that can prove it
precisely. Widening the claim needs new evidence of the same quality.

The middle row is the load-bearing one — if file scanning already caught a mass
deletion, this scope would be redundant — and it was an assumption until it was
tested. The defensible statement is the narrow one: **one mass deletion, on one
pair of snapshots, was not detected.** That justifies the scope; it does not yet
characterise where the detection floor sits. See [`docs/MVP-DESIGN.md`](docs/MVP-DESIGN.md) §1.1.1.

## What it is not

- Not multi-category. Data theft, insider misuse and posture drift are out of scope
  — the replication record carries writes, not reads, and not identity.
- **Not a detector for file-level encryption.** If an attacker stops the database
  service and encrypts files on disk — which is what most ransomware does first —
  the database commits nothing and Quell sees nothing. That is filesystem and
  backup-scanning ground. Quell still contributes the last clean committed
  transaction before the source fell silent.
- **Not able to see schema changes.** PostgreSQL does not replicate DDL, and the
  logical replication protocol has no DDL message type. `DROP TABLE` and partition
  drops are invisible: measured on a live database, a table went from 190 rows to
  zero and produced **zero** events (`scripts/probe-partition-visibility.sql`).
  Quell can notice that a table shrank, by sampling its size, but it cannot say
  what happened. It reports that as a gap, never as a detection.
- Not an attribution product. Actor is best-effort and reported as `unknown` when
  it is unknown, never guessed and never backfilled with the monitoring account.
- Not automated response, restoration, or backup certification.
- **Not a verdict engine.** Quell does not decide what is an incident. It emits
  evidence and attributes; scoring, suppression and incident folding belong to the
  platform it runs inside (§12.3).

## How it works

Quell reads committed transactions and runs each analysis window through three
detectors. It can get those transactions two ways, and the demo uses both:

```text
direct    PostgreSQL ──logical replication──► quell-stream (owns the slot + ack)
                                              │  capture ledger, fsynced before ack
                                              ▼
bus       ─────────────────── Redis event bus ───────────────────────────────►  quell
          (quell-publish puts the capture ledger here; the platform reads it too) │
                                                                                  ▼
                                                                     consumer ledger
                                                                            │
                                                          features ─► three detectors
                                                                            │
                                                          a finding per detector
```

**Three detectors, one stream of evidence.** Each asks a different question of the
same window — what was deleted, what was rewritten in place, what was copied in —
and each finding names the detector that raised it. All three run on every window;
most of the time all three are quiet. The platform correlates them; Quell does not.

**Nothing above the ledger knows which engine an event came from.** That seam is
what makes MySQL a new capture path rather than a second product — it is not built,
and the seam is enforced by a test rather than a convention.

**Table size is a side input**, because a row count without a denominator is weak
evidence. It is supplied at the command line (`-sizes`); nothing samples it
automatically yet. Where no size is known, the verdict says so rather than guessing.

**Quell decides, and then it says so.** Each detector produces a verdict — finding,
undecidable, suppressed, below threshold — and every check it ran travels with it,
including the ones that declined to explain the event away. Scoring across signals
and opening incidents belong to the platform.

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the stage contracts — its
diagram is being redrawn for the two-path shape above.

## The hard part

Detecting a large deletion is about forty lines of code. **Not firing on the fifty
legitimate ones is the entire product.** Every one of these is also a large
deletion:

nightly retention purge · quarterly partition drop · GDPR erasure sweep ·
ETL truncate-and-reload · migration backfill · test-data reseed

Discrimination is where the design effort goes, and where the evaluation bar sits.
See [`docs/MVP-DESIGN.md`](docs/MVP-DESIGN.md) §3 and [`docs/design/features.md`](docs/design/features.md) §6.4.

## Documents

| Document | What it carries |
|---|---|
| [`docs/MVP-DESIGN.md`](docs/MVP-DESIGN.md) | Design and reasoning. Source of truth; §6 indexes the per-stage documents under [`docs/design/`](docs/design). |
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) | Diagram, stage contracts, seams, concurrency, deployment. |
| [`docs/design/integration.md`](docs/design/integration.md) | How Quell runs inside the dbwatch platform: the event bus, signals not verdicts, and what was verified about the bus rather than assumed. |
| [`docs/DEMO.md`](docs/DEMO.md) | Running the demo: the commands, what to say at each beat, and what to do when something breaks. |
| [`docs/NEXT.md`](docs/NEXT.md) | The open design gaps, each with the smallest change that closes it and the test that proves it |
| [`internal/bus`](internal/bus) | The wire format shared with the dbwatch platform: one committed transaction encoded as row events, and reassembled only when it arrives whole. |
| [`cmd/quell-stream`](cmd/quell-stream) | The connector: committed transactions from a live PostgreSQL, decoded with `pgoutput`, accepted into the ledger, and only then acknowledged. |
| [`internal/supervisor`](internal/supervisor) | Keeps a source running across the failures a database hands out routinely: one restart used to end monitoring permanently, while the abandoned slot filled the customer's disk. |
| [`internal/source/dbwatch`](internal/source/dbwatch) | Reading committed transactions from the platform's event bus, which is what makes Quell indifferent to the database engine. |
| [`internal/signal`](internal/signal) | The seam to Elastio's platform: a finding translated into the signal their scoring layer consumes, with the discriminators carried through whole rather than flattened into a weight. |
| [`deploy/terraform/aws-fargate`](deploy/terraform/aws-fargate/README.md) | Running `quell-agent` on AWS Fargate. The module moved to [`elastio/elastio-stack`](https://github.com/elastio/elastio-stack/tree/master/database-monitoring/terraform) (registry source `terraform.cloudsmith.io/public/elastio-database-monitoring-agent/aws`); this is a pointer to it. |
| [`CLAUDE.md`](CLAUDE.md) | Working agreement: invariants, definition of done, conventions. |

## Getting started

```bash
# report on recorded evidence -- the product's output surface
go run ./cmd/quell -source db-prod-01 -sizes sizes.json < evidence.ndjson
go run ./cmd/quell -json -sizes sizes.json < evidence.ndjson   # for a machine

# straight from a live database, in one pipeline
scripts/capture-stream.sh <container> <db> <user> <slot> \
  | go run ./cmd/tools/quell-capture -source db-prod-01 -out - \
  | go run ./cmd/quell -source db-prod-01 -sizes sizes.json

make check          # docs checks + test + test-race, the gate CI runs
make test           # unit and property tests
make corpus         # replay the fixture corpus, emit a results table
make separation     # which features separate which scenario pairs, and by how much
make boundary       # recovery-boundary accuracy against declared onsets
make rules          # M2 exit gate: findings on the malicious corpus, none on the benign
```

Two measurement instruments need a live PostgreSQL and are not part of `make check`:

```bash
# capture a real stream and compare it against the authored corpus
scripts/capture-stream.sh <container> <db> <user> <slot> | go run ./cmd/tools/quell-capture -against testdata/corpus

# does a batched job's quantisation survive being measured inside a real stream?
scripts/probe-stream-dilution.sh <container> <db> <user>

# drive real versions of all ten benign scenarios and capture each one twice:
# alone, and with ordinary application traffic committing beside it
scripts/workload.sh <container> <db> <user> ./captured
```

### The demo, with the dashboard

```bash
# 1. serve dbwatch's dashboard, backed by Quell instead of the platform
go run ./cmd/quell-ui        # then open http://localhost:8000

# 2. run the demo, posting each beat to the board as it goes
bash scripts/demo.sh --ui http://localhost:8000
```

Add `--via redis://localhost:6379/0` and the evidence crosses the platform's
event bus on its way to the verdict — the topology a deployment has, and the
reason the same demo works for a MySQL customer. The verdict is identical either
way, byte for byte, because a finding is derived from its evidence.

```bash
bash scripts/demo-validate.sh   # will the demo work? both paths, checked
```

[`docs/DEMO.md`](docs/DEMO.md) is the runbook — preflight, talk track, and what
to do when something breaks. `demo-validate.sh` answers "is this going to work in
front of people" as a command rather than from memory, and the nightly runs it,
so a demo that stops working is noticed before the meeting rather than during
it.

`cmd/quell-ui` serves dbwatch's own `demo/web_ui.html` **unmodified** and answers
the two endpoints it polls, so the dashboard cannot tell that Quell is replying
rather than the platform. The one substitution is the page's hard-coded API
origin, which is pointed back at whoever served it.

It is a **demo surface, not the integration**. The real path is Quell emitting
signals onto the dbwatch bus for the platform's own scoring engine — see
[`docs/design/integration.md`](docs/design/integration.md).

## Milestones

| Milestone | Contents | Exit gate | Status |
|---|---|---|---|
| **M1** | Transaction envelope, ledger, replay harness, fixture corpus | Replay is byte-stable; duplicate delivery yields one logical record | **met** |
| **M2** | Features, rules, discriminators | Findings on every malicious fixture, none on the benign set, boundary error within one transaction | **partly met — see below** |
| **M3** | Live `pgoutput` decoder, durable acknowledgement, enrichment, health | Fault matrix passes; no loss or logical duplication; slot-retention valve fires | **contents mostly built, gate not met — see below** |
| **M4** | Backup metadata correlation, candidate recovery point | Fixture with backup metadata selects the expected pre-boundary candidate | not started |

### Where M3 actually stands

Stated item by item rather than as one word, because "partly met" is the phrasing
that let this row sit at *not started* while four of its packages were on `main`.

| Contents | State |
|---|---|
| Live `pgoutput` decoder | built — `internal/pgoutput`, decoded against recorded bytes and a live server |
| Durable acknowledgement | built — `internal/pipeline`; a source never acknowledges past what the ledger holds |
| Enrichment | built — `internal/enrich` |
| Live transport | built — `internal/replication`, `pgconn` only |
| Slot-retention observation | built — `internal/retention`; what the valve *does* is an open decision |
| Health | **partly** — `Conn.Liveness` separates a quiet database from a dead stream, which is the ambiguity health rests on. The agent reports `degraded` after a minute in which nothing was heard, including a stream that never heard anything, and reconnects after two (#21). Those are engineering defaults, not a reviewed product policy |
| Fault matrix | **passes** — `internal/pipeline`, seven placements across three points in the accept/acknowledge cycle; exactly-once after replaying, and no loss after resuming from the checkpoint |

The **gate** is a different question and is not met. The fault matrix now passes,
but the valve observes without acting, and health has its measurement without a policy. Contents built is not a gate passed —
conflating the two is what made this row wrong in the first place.

### Where M2 actually stands

Its gate has three clauses and they are not in the same state. Reporting M2 as a
single tick would hide which one is missing.

| Clause | Status |
|---|---|
| **None on the benign set** | **one exception, accepted** — 1 HIGH **finding** (`ben-14-test-data-reseed`) across 13 benign scenarios, 12 of which the gate grades (`ben-10` is not gradeable). It is named in the gate rather than counted, so a second one fails the build. `make rules`. **This counts rule findings, not what Quell emits:** at the signal boundary the same 13 benign scenarios produce 1 HIGH, 8 INFO and 4 silent, because `undecidable` becomes an INFO signal. Eight INFO signals are not eight false positives — but until D-3 and D-5 say whether INFO reaches a person, this is a finding rate and not an alert rate, and it must not be quoted as one |
| Findings on every malicious fixture | **8 of 11.** `mal-02`, `mal-03` and `mal-10b` fall below the reporting threshold. `mix-02` is now caught: refill compares identities rather than counting rows, so 357 unrelated inserts no longer excuse 383 deletions that never came back (#65, §6.8) |
| Boundary error within one transaction | **not met, and for a structural reason.** Several estimators hit error exactly 0 — the documented "+14 late" is a fact about one threshold value, not the family. But zero-spurious needs a threshold ≥ 2000 while nominating at all needs ≤ 539, so **no fixed threshold can pass at any tuning** (#61). The clause also rests on 2 scenarios, effectively 1 |

The benign clause is the one that had to hold, and it does. The three missed
malicious scenarios are a stated limitation rather than a tuning gap: `mal-03`
sits at proportion **0.570** against a routine nightly purge at **0.573**, so no
threshold divides them at any value. Separating those needs periodicity, which
needs history the MVP does not keep. See [`docs/design/rules.md`](docs/design/rules.md) §6.8.

That pair of numbers was re-derived after #67, which found that 57 of `mal-03`'s
228 deletions removed a row that was already gone. The conclusion survives and
the figure is unchanged — the repair points those deletions at rows that exist
rather than removing them, because the scenario declares how many rows each
transaction takes. It is quoted here as a measurement of a stream a database
could actually produce, which until now it was not.

No estimator is wired to a finding yet, so a `Finding` carries no recovery
boundary. That matters more than the missed detections — the design's own position
is that the boundary must exist **whether or not detection fires**, because the
boundary is what the recovery side consumes.

It is deliberately **not** the next piece of work. The fixture it would be graded
against still declares an onset its own stream contradicts (#60), so tuning an
estimator now would be tuning against a broken target. It no longer deletes 3.3×
the rows its table holds: #59 sized the ramp against the table, and the corpus
generator now refuses any scenario that destroys rows the manifest says are not
there.

M1 and M2 need no database at all — fixtures are hand-authored NDJSON — so
evaluation and connector work proceed in parallel rather than in series. The
measurement instruments (`scripts/workload.sh`, `scripts/probe-*`) do need one,
and are not part of `make check` for that reason.

**M2 is the decision point.** If bulk deletion cannot be separated from routine
database operations at an acceptable rate, that is worth knowing after a few weeks
rather than after a full build, and it is reached without writing a decoder.

## Decision log

Scope and design decisions are recorded here so this file stays a conversation
artifact rather than silently becoming a specification. An open question stays open
until an owner is named next to it.

| Date | Decision | Owner | Rationale |
|---|---|---|---|
| 2026-11-24 | The deletion detector learns per-relation turnover for a learning period, then suppresses routine emptying of the tables it learned. On by default, 14 days; `ELASTIO_DBMON_LEARN_DAYS=0` on agents where attacks are staged. A suppressed finding explains itself in plain words for a security lead | Anshuman (2026-11-24); Greg to confirm | 97 HIGH false positives in 37 benign days on dev `catalog`, every one from a small queue or lease table. Per relation, not per hour; frozen after learning; a declared limit wins. A monthly job is not learned in 14 days |
| 2026-08-30 | **Superseded in code, not yet in intent:** the signal path emits on `finding` and `undecidable` only, so `suppressed`, `below_threshold` and `observation_with_gap` are silent | open — needs Gary | PR #187 chose the narrow set without revisiting the row below. An outside review found the contradiction. `observation_with_gap` is the one that matters: it is destruction seen through a coverage gap, and dropping it makes a gap indistinguishable from quiet |
| 2026-08-21 | Quell emits signals, never silence; no thresholds and no suppression | Gary | Deciding what is an incident belongs to a layer that can see more than one signal at a time, and is fused with attack events from the recovery side |
| 2026-08-21 | Detection reads the dbwatch event bus, not a database directly | Gary | The bus is already the engine-neutral boundary and normalises two engines; reading it makes MySQL free and changes nothing above `internal/source` |
| 2026-08-21 | Keep the platform's PostgreSQL connector rather than converting it to Quell's decoder | Gary | Converting it is not where the value is. Deferred to the last responsible moment; the fidelity and acknowledgement costs are recorded in §12.5 and §12.6.3 |
| 2026-08-17 | PostgreSQL-first; MySQL deferred | Gary | Splitting correctness work across two change-data models before either is proven |
| 2026-08-18 | Narrow the MVP to bulk deletion only | Gary, Greg | Competitor's first-listed signal, confirmed coverage gap, exactly measurable from the log |
| 2026-08-18 | Recorder with a discriminator, not a detector | Gary | The recovery boundary must not depend on threshold tuning |
| 2026-08-18 | Proportion of table is the primary feature | Gary | A row count without a denominator is not a signal |
| 2026-08-19 | Simple first: one process, no Redis, SQLite ledger | Gary | The prototype's distributed-by-default shape is why it cannot be tested |
| 2026-08-19 | Benign corpus captured from a real database, not authored | Gary | Synthetic benign fixtures encode what we imagine normal looks like, and discriminators get tuned to the imagination |
| — | Which backup or PITR source integrates first | *unassigned* | Recovery-point value depends on real backup metadata |
| — | Retention and redaction policy for captured values | *unassigned* | Content matching competes with privacy constraints |
| — | Whether `Quell` is the product name and `DBWatch` only a code name | *unassigned* | Avoids premature churn while naming is unsettled |

## Relationship to the prototype

There are two prototypes and they play different roles.

**`dbwatch` (Python) is the platform Quell runs inside.** Its CDC connectors, event
bus, behavioural profiler, storage and incident manager are live infrastructure,
not reference material. Quell subscribes to its event bus and emits signals back
into its scoring path. The integration, and what was verified about it, is in
[`docs/design/integration.md`](docs/design/integration.md).

**`dbwatch-go` (Go, under `seqql`) is reference, not foundation.** Its capture and
durability defects are catalogued in [`CLAUDE.md`](CLAUDE.md) as a do-not-reproduce
list — including a bus that acknowledges an entry the moment it is handed to a
channel, which is the same class of defect as the in-memory ledger this project
still carries. §12.6.4 records all three instances, because the pattern is more
instructive than any one of them.

## An honest note on maturity

The design is settled; the claim is not validated. Nobody has yet shown that
database change data can separate an attack from a database administrator doing
their job at an acceptable false-positive rate. That is what M2 exists to find out,
and a clear negative result reached in weeks is a good outcome.

### Agent release versions and notes

`VERSION` is the semantic release base. Master builds publish `X.Y.Z-dev.<workflow run number>`; reruns retain the same version. Stable tags remain `agent-vX.Y.Z`. The immutable `master-<sha>` alias remains available for support, while the binary reports its release version. Keep `RELEASE-NOTES.md` aligned with the release base before publication.

After signing, CI registers each build's exact version, digest and notes in Elastio's existing version registry. Stable tags also create a GitHub release; development builds use only the registry. The repository's `VERSIONS_API_URL` variable points at the appliance registry, `https://registry.devops.elastio.us`, and `VERSIONS_API_TOKEN` is a `bsak_` API key of its `ci-register` account named for this repository, so it can be revoked alone. Missing configuration fails the job before anything is built; once the image is signed, a registry that is unreachable or answers 5xx is a warning, never a failed release, because registration is idempotent and a rerun repairs it; a 4xx -- an expired key, a wrong URL, a refused body -- fails the job, so a release cannot go green without its notes. Development publication intentionally repeats the idempotent `master-31c904c` notes backfill so newly configured registries can serve still-installed historical agents. Historical unnumbered builds are never relabelled as a semantic release.

### Encryption detector release build

`release-agent.yml` builds the detector image per architecture on a native runner -- `ubuntu-latest` for amd64, `ubuntu-24.04-arm` for arm64 -- pushes each by digest, and a final job merges them into one manifest list and signs it with AWS credentials minted for that job. It used to build arm64 under QEMU: in run 37004854908 `cargo chef cook` took 6.3 minutes natively and 75 emulated, and signing then failed because the one-hour OIDC session had expired. The dependency layer is kept in the GitHub Actions cache per architecture.

The manifest list's digest is taken from the index the job just created, after every tag resolves to an index of exactly the per-architecture images it built; a tag read back from ECR Public can briefly return its previous value, which is how 0.1.11 signed 0.1.10's index (#29). An image counts as published only when `cosign verify` passes against the signing key in force, so a signature left by a rotated key does not count. A pushed image that does not verify is signed in place rather than skipped or rebuilt. Every release job carries a `timeout-minutes`.

### Release ECR copy, for pulls through the appliance registry

After each image is signed on ECR Public, the release job copies it into Elastio's private release ECR (`648105227319.dkr.ecr.us-east-2.amazonaws.com`, through `GitHub-OIDC-DbmonAgent-ECR-Dev-RW` on master and `GitHub-OIDC-DbmonAgent-ECR-Prod-RW` on release tags, each able to push only to its own prefix): `development/<image>` from master, `production/<image>` from `agent-v*` tags, under the same tags as ECR Public. The copy is `docker buildx imagetools create` from the signed public manifest list and the job fails unless the private digest equals the public one; the copy is then signed with the same KMS key, because a signature is stored beside the image in its own repository. The appliance registry (`registry.devops.elastio.us`) serves these repositories to updaters as a pull-through, so the registry path and ECR Public serve byte-identical, independently verifiable images. A failure to publish the private copy fails the release. The detector's plan also covers the private copy: when ECR Public already holds the pinned detector, signed, nothing is built, but the publish job still checks that the release ECR holds the same digest and that it verifies, and copies or signs it if not, so an unchanged pin still reaches it.

The job logs Docker in to the release ECR first and mints the artifacts-account credentials afterwards, so cosign signs with credentials minted minutes earlier: the KMS key lives in the artifacts account and the push goes to another. How updaters choose between the registry and ECR Public, and why ECS always runs the ECR Public reference, is in [`deploy/updater/README.md`](deploy/updater/README.md).

The same job publishes the updater image, `elastio-database-monitoring-updater`, built from `deploy/updater`, as a second matrix entry with the same tags, registries, signature and private copy. Before it is built, the channel's signing public key is read from the KMS key that signs the release (`cosign public-key`) into `deploy/updater/keys/`, so an updater built for a channel trusts that channel's signatures and no other. Only the agent entry creates the GitHub release and registers a version.

### Four-minute pull-request CI

CI runs vet/corpus and four exhaustive Go package lanes in parallel. Every test
runs once with race detection, with PostgreSQL, Redis and native ED available
from the start. New packages default to the core lane. The source-derived live
guard rejects omitted parents and skipped child cases, without counting child
passes as additional top-level tests. All test lanes have a four-minute timeout;
the existing required Build and test check aggregates every lane and gate.

The published native ED 0.1.0 image is pinned by immutable digest in
`third_party/ed.image`, with its actual source revision pinned by the gitlink.
The launcher verifies those revisions match, so CI pulls the existing image
instead of compiling Rust. ED source is unchanged. Commit-specific lane caches
retain compiled race packages, and superseded CI runs are cancelled.

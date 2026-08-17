# Quell database ransomware analysis MVP

> Status: discussion draft, 2026-08-17. This is a proposal for review with the
> original owner, not a committed roadmap or a claim about current capabilities.

## Product hypothesis

For a PostgreSQL database affected by a destructive or encryption-like attack,
Quell can identify the first suspicious transaction, explain the affected data
and dependencies, and propose a defensible recovery boundary faster than a
human can reconstruct the incident from database and backup logs.

The MVP is a recovery decision-support product. Detection is necessary, but the
distinctive output is the chain from suspicious mutation to blast radius to a
candidate restore point. Quell must label that restore point as a recommendation,
not certify that a backup is safe.

## Proposed scope

### In scope

- PostgreSQL as the only acceptance-tested source.
- Ordered, transaction-aware capture of INSERT, UPDATE, DELETE and TRUNCATE.
- Four evidence-producing detector families:
  - mass or accelerating mutation;
  - entropy or structural shift in changed values;
  - blast-radius expansion across tables and relationships;
  - change-point analysis that nominates a first suspicious transaction.
- A small schema/dependency graph based on catalogs and foreign keys.
- Incident correlation with an evidence timeline and confidence/reason codes.
- Import of backup metadata sufficient to place snapshots or recovery points on
  the incident timeline.
- A replayable evaluation corpus containing benign bulk jobs and malicious
  mutation scenarios.
- A read API and a minimal operator view or report for the incident narrative.

### Explicitly deferred

- MySQL as an MVP acceptance target. Keep the connector experimental if useful.
- Read-only exfiltration and complete SELECT/COPY visibility.
- The AppSec/vulnerability-analysis track described by the current API.
- LLM participation in the streaming detection decision.
- Automatic blocking, account disablement, IP blocking or restore execution.
- Compliance reports as evidence of product effectiveness.
- Precise client IP/application/session attribution until an audit telemetry
  source is selected and validated.

## Proposed system boundary

```mermaid
flowchart LR
    PG[PostgreSQL WAL] --> C[Transaction-aware capture]
    CAT[Catalog snapshot] --> G[Schema graph]
    B[Backup metadata] --> T[Recovery timeline]
    C --> L[Durable evidence ledger]
    L --> F[Shared feature pipeline]
    G --> F
    F --> D[Focused detectors]
    D --> I[Incident correlation]
    I --> T
    T --> API[API and operator report]
```

Redis Streams may remain the transport, and PostgreSQL may remain the incident
store. The important boundary change is that source events must first become a
durable, replayable evidence record. A transport acknowledgement must mean the
event has either been durably processed or is recoverably pending.

## Current prototype versus MVP

| Area | Current Go prototype | MVP requirement | Status |
|---|---|---|---|
| Source capture | PostgreSQL `test_decoding` parser and MySQL binlog connector | Validated PostgreSQL transaction decoding with restart checkpoints | Rework proposed |
| Event transport | Redis Streams consumer groups | At-least-once processing, pending recovery and idempotency | Rework proposed |
| Detection | 25 detectors spanning ransomware, exfiltration, insider threat and posture | Four measurable ransomware/recovery detector families | Narrow proposed |
| Baselines | Detector-local Redis state; profile store exists | Shared feature/profile contract used by the live pipeline | Integration proposed |
| Evidence | Incidents and qualifying signals are stored | Raw/derived evidence sufficient for replay and explanation | Missing |
| Recovery | Incident timeline API | Backup-correlated recovery boundary and uncertainty | Missing |
| Attribution | Connector credentials populate actor; IP/application are not reliable | Clearly label unknown fields or add a validated audit source | Decision needed |
| Product surface | Large REST API, reports and integrations | Small incident/evidence/recovery workflow | Narrow proposed |

## MVP outputs

For each evaluated incident, the product should return:

1. The nominated first suspicious transaction or a bounded uncertainty window.
2. The mutation pattern and evidence that caused the nomination.
3. Directly affected tables, estimated rows and graph-expanded dependencies.
4. A time-ordered evidence trail with source positions/transaction identifiers.
5. The latest candidate recovery point before the boundary, its provenance and
   any validation still required.
6. A machine-readable confidence score plus stable reason codes.

## Acceptance criteria under discussion

- A restart during ingest does not silently lose a committed source transaction.
- Replaying identical evidence produces identical incident boundaries and does
  not duplicate incidents or signals.
- Every output can be traced to retained source or derived evidence.
- The evaluation corpus measures detection delay, boundary error, recall and
  false positives against agreed benign and malicious scenarios.
- At least one benign bulk maintenance scenario is distinguishable from each
  malicious scenario using documented evidence, not a demo-only exception.
- A reviewer can reconstruct why a recovery point was proposed without reading
  service logs or trusting an LLM summary.
- Retention, redaction and access controls are documented for captured values.

Numeric targets should be set only after the owner confirms the intended buyer,
data sizes and recovery workflow. The replay baseline should then freeze those
targets before implementation is declared complete.

## Decisions to make with the owner

| Question | Proposed starting position | Why it matters |
|---|---|---|
| Who is the MVP operator? | Incident responder or recovery operator | Determines the primary workflow and vocabulary |
| Which PostgreSQL versions/topologies? | One supported major version, single primary | Controls the capture and test matrix |
| Is a database extension acceptable? | Prefer external logical replication first | Changes deployability and telemetry quality |
| May changed values be retained? | Configurable sampling/redaction, off by policy for sensitive columns | Entropy evidence competes with privacy constraints |
| What backup system is first? | One provider with a small import adapter | Recovery-point value depends on real backup metadata |
| What is an acceptable restore recommendation? | Candidate point plus uncertainty and validation checklist | Prevents an unsafe “known clean” claim |
| Is MySQL part of the first customer trial? | No, unless a named design partner requires it | Avoids splitting correctness work across two CDC models |
| What benign workloads must never page? | Obtain real bulk-load, migration and maintenance examples | Defines the false-positive bar |
| Is `Quell` the product and `DBWatch` only a code name? | Rename after the scope decision | Avoids premature churn while ownership is unsettled |
| What evidence retention is permissible? | Metadata by default; bounded encrypted samples by policy | Drives storage, privacy and explainability design |

## Open technical spikes

- Compare native `pgoutput` decoding with a deliberately supported alternative;
  the current connector requests `pgoutput` but only implements a textual
  `test_decoding` parser.
- Prove restart behavior from a persisted LSN and Redis pending-entry recovery.
- Establish what DDL and actor/session context needs an additional audit source.
- Define a canonical transaction envelope before changing detector logic.
- Obtain one real backup metadata sample and prove timeline correlation.
- Turn the existing chaos workload into deterministic labeled replay fixtures.

## Change protocol

Open questions remain open until an owner is named next to the decision. Changes
to scope or acceptance criteria should be recorded below, so this file stays
useful as a conversation artifact rather than silently becoming a specification.

| Date | Decision | Owner | Evidence or rationale |
|---|---|---|---|
| 2026-08-17 | Initial PostgreSQL-first proposal created | Unassigned | Repository, solutions brief and prior vulnerability-analysis discussion |
# quell

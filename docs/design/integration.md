# Integration: Quell inside the dbwatch platform

Quell does not run alone. It is the detection stage inside the dbwatch platform,
reading from that platform's event bus and emitting signals back into its scoring
and incident path.

This document records the shape, the decisions behind it, and — because several
of them were checked rather than assumed — what was verified and how.

## 12 The shape

Quell owns its replication slot. Every box below follows from that, and it is
the one thing the prototype's connector got wrong: it acknowledged positions
before anything was durable (§12.6.3), so the record could have holes nobody
could see. Here the acknowledgement is released only after the evidence is on
disk, and nothing upstream of Quell is trusted to have done that.

```
   PostgreSQL
        │ logical replication — a publication and a pgoutput slot Quell owns
        ▼
  ┌───────────────────────────────────────────────────────────────────┐
  │  quell-stream                         owns the slot · owns the ACK │
  │  decode every commit ─► evidence.Envelope                          │
  │  capture ledger, fsynced BEFORE the position is acknowledged        │
  └───────────────┬───────────────────────────────┬───────────────────┘
                  │ the ledger file               │ quell-publish
                  │ (direct path)                 ▼
                  │                  ┌───────────────────────────────┐
                  │                  │  Redis Streams                │
                  │                  │  dbwatch:events:<db_id>       │
                  │                  │  the platform's own bus format│
                  │                  └───────────────┬───────────────┘
                  │                                  │ quell -bus (bus path)
                  ▼                                  ▼
  ┌───────────────────────────────────────────────────────────────────┐
  │  quell                                                             │
  │  consumer ledger on the bus path — a second record, see below      │
  │  enrich ─► features ─► three detectors, one finding each           │
  │            bulk deletion · bulk overwrite · bulk copy              │
  └───────────────────────────────┬───────────────────────────────────┘
                                  │ one Signal per finding (SAD 5.3)
                                  ▼
                  ┌───────────────────────────────┐
                  │  quell-ui (demo)              │
                  │  answers the dashboard's      │
                  │  endpoints in place of the    │
                  │  platform's scoring engine    │
                  │  and incident manager         │
                  └───────────────────────────────┘
```

Two paths into `quell`, and the demo runs both. The direct path is the product:
one process captures, one judges, and the file between them is the evidence.
The bus path is the seam to the platform: `quell-publish` puts the same
envelopes on Redis Streams in the platform's event format, and `quell -bus`
consumes them the way the platform's own components would.

### 12.0 What the demo actually runs

The diagram is not aspirational. `scripts/demo.sh` runs it, and
`scripts/demo-validate.sh` checks that it did, on both paths:

| box | what runs it |
|---|---|
| `quell-stream` | `internal/replication` + `internal/pgoutput`, a publication and a `pgoutput` slot, supervised by `internal/supervisor` so a restart reconnects instead of ending monitoring |
| capture ledger | `internal/ledger.OpenFile` — appended and fsynced before any position is acknowledged |
| Redis Streams | `cmd/quell-publish` writing `internal/bus`'s format, with `--via`; the ledger file directly without it |
| the bus consumer | `internal/source/dbwatch`, reassembling transactions from row events |
| enrich → features → three detectors | `cmd/quell`, judging what a ledger holds |
| Signal → incident view | `cmd/quell-ui`, serving dbwatch's own dashboard page |

**Two ledgers on the bus path, for two reasons.** `quell-stream` keeps one
because it ACKNOWLEDGES, and a source may never acknowledge a position whose
evidence is not durably accepted. `quell` keeps one because it JUDGES, and a
finding computed from a buffer says "this is what I saw" where one computed from
the record says "this is what is on file". They are different claims by
different components, not one record written twice.

The platform's own components — scoring engine, incident manager, suppression —
are not drawn. `cmd/quell-ui` stands in for them by answering the dashboard's
endpoints directly.

### 12.1 Why there is a bus at all

Quell does not need it. `quell-stream` reads PostgreSQL directly, with a binary
`pgoutput` decoder that keeps more of each event than the prototype's text parser
did (§12.5), and `quell` judges the capture ledger as a file. The bus exists
because the platform reads one, in this format: the demo has to prove that what
Quell publishes is what the platform can consume (§12.5.2), and that a consumer
reading the bus reaches the same findings as one reading the file.

Everything above `internal/source` is engine-neutral: it reads `evidence.Envelope`
and nothing else. A second engine is a second decoder below that line —
`internal/pgoutput` has one sibling today, the fixture replayer, and a MySQL
binlog reader would be another — and no code above it changes. MySQL is not
built.

### 12.2 The bus consumer implements Source and NOT Checkpointer

`internal/source` separates the two deliberately:

> It is deliberately separate from `Source`: a fixture source has no checkpoint to
> keep, and forcing one on it would be a method that exists only to return nil.

A bus consumer is exactly that case. The acknowledgement belongs to
`quell-stream`, upstream of the bus, where the capture ledger is; the consumer
stores evidence and acknowledges nothing. `pipeline.New` already models this —
`ack` is nil for sources with nothing to acknowledge — so this required no change
to the pipeline at all.

The consequence is stated: **the bus path's completeness is capped by
`quell-stream`'s** — which is Quell's own, and holds the acknowledge-after-durable
rule that §12.6.3 shows the prototype did not.

## 12.3 Quell emits signals, never silence

> **Superseded in part.** This is the shape the design started from, and two of
> its claims no longer hold: rules now reach a verdict — no destruction, below
> threshold, undecidable, or a finding — and a quiet window produces no signal
> (§12.3.0). What survives is the rest: every finding carries its checks whole,
> the discriminators are attributes rather than vetoes (§12.3.1), and precision
> beyond the customer's own ceiling is the platform's to add (§12.3.2).

This was the decision that shaped everything else.

Quell describes; it does not decide. Every destructive transaction produces a
signal carrying what was destroyed and every attribute that might bear on whether
it matters. There is no threshold that converts a finding into nothing, and no
suppressor that withholds one.

*Illustrative of the target output — the row count, position and time are from a
real end-to-end run against a live server; the actor is shown as the design
intended it, but the protocol does not carry one and neither Quell nor the
prototype's connector can supply it (§12.5).*

    public.orders — 4,902 rows deleted in one transaction at 21:00:00 UTC,
    position 22/CC29CDE0, actor app_user@10.0.0.14.
    Proportion 100% (size known). Refill by count 0.00, by identity 0.00.
    Keys contiguous 1-4902. Not matched to any declared job.

### 12.2.1 A coverage gap is reported as a gap, not a status

Greg confirmed on 2026-08-30 that Quell is a monitor: an operator acts on an
alert. That makes **silence load-bearing** — it has to mean *nothing happened*. If
it can also mean *we were blind for a while*, nobody can tell the two apart, and
the product is unreliable in the one way that matters.

Two observations mean the record has a hole, and the gap finding leads with
them rather than reporting them as fields:

- **`wal_status = lost`** — the server has already discarded write-ahead log this
  slot still required. What the discarded range held cannot be re-read from this
  source; how far Quell's own evidence reaches is what the ledger says, and the
  finding carries that boundary (below).
- **The slot no longer exists** — the position went with it, so what committed
  after the last position Quell's ledger holds cannot be read from this source.

Both print `COVERAGE GAP` and say plainly that silence from this source is no
longer evidence that nothing happened; `retentionLine`, the ledger-less fallback,
says the same without claiming a boundary. Everything else `retentionLine` reports
answers a different question — what the slot is costing the database — and a slot
doing its job stays a cost report. An alarm that fires on healthy slots trains an
operator to ignore the one that matters.

Since 2026-09-01 both also reach the platform: `quell-stream -signal <path>`
writes a `quell.coverage_gap` signal in the SAD 5.3 shape — `INFO`, confidence
1, correlated to the source, carrying the slot, the reason, the moment it was
observed, the last position Quell's ledger holds and the lineage it belongs
to — the boundary Quell vouches for, never the server's `confirmed_flush_lsn`,
which trails it whenever the acknowledgement has not gone out and vanishes with
the slot — and the server's position beside it as context; the sentence and
the check are built from the same record (each in the identity, so each look is its own
timed event) — and removes it when the slot is healthy, so a blind
hour and a quiet hour no longer look the same to whatever reads the signals. (`cmd/quell-ui` does not ingest it: the demo has no beat that drops a
slot, and the seam is the file, not the board.)

**When it is reported, and the split with the platform (decided 2026-09-02).**
The gap is observed when the stream ends — at every exit, which in the
reference deployment is every window — and at a failed start. It is *not*
observed while `quell-stream` is retrying a connection: with `-attempts 0` a
lost or missing slot is retried without end and the reporter is never reached,
so that combination is documented here rather than supported — and
`quell-stream` says so on the terminal at the first failed connection of every
run of failures, naming the platform's liveness expectation as what notices
the silence. Two reasons this
is delegated rather than built. A slot being lost is one way a source goes
silent; a dead process, a rebooted host and a partition are others, and no
reporter inside the process can speak from any of them. And the reference
deployment runs `quell-stream` per window, where every exit reports.

| Quell | Elastio |
|---|---|
| observe the slot and the ledger, and report a gap at every exit and failed start, with its lineage and boundary | expect each source to speak — a **liveness expectation per source** (a heartbeat, or "no evidence and no signal for N minutes") — because only the platform can see that nothing arrived |
| keep each observation its own timed event | group repeated observations into one incident; rank, notify, resolve; decide severity and escalation |
| clear the signal at the next healthy exit | treat silence from a source with an open gap as blind, not quiet |

Elastio cannot tell "quiet database" from "Quell is blind" if it receives
nothing at all, and that is exactly the case a liveness expectation exists for.
**Reporting the gap during retries — before the first backoff, and clearing it
on reconnect without waiting for the stream to end — is deferred.** Its
trigger: a customer running `quell-stream` as a single long-lived process
rather than per window. Tracked in [`../NEXT.md`](../NEXT.md).

Note what this does *not* do: no repair, no backfill, no re-read. The log is gone.
The honest response is to say so.

### 12.3.0 The shape the platform consumes

`internal/signal` translates a finding into the shape Elastio's scoring layer
takes (SAD 5.3): `detector_id`, `severity`, `confidence`, `correlation_key`,
`commit_time`, `event_ref`, the discriminators as evidence, `window_closed_by`
(the rule that bounded the window, so a per-window ceiling has its unit), and
on a coverage-gap signal a `coverage` record (slot, lineage, reason, when it was
observed, the ledger's boundary and the server's position). `quell -signal
<file>` writes one per detector beside the report; `quell-stream -signal` writes
the gap.

It is a translation and nothing more. No score, no decay, no threshold, no
incident — those are the layer this feeds, and building them here would be
building their product rather than handing them ours. Each signal stands
alone: three detectors and a gap signal, and Quell correlates none of them.

Four choices worth stating, because each is a place the translation could have
lied:

- **Silence produces no signal, and no file.** A detector emitting nothing for a
  quiet window is their contract. A file that always has content would make "no
  signal" indistinguishable from "the run did not happen".
- **Undecidable produces an INFO signal, not silence.** "Destruction happened and
  we could not judge its scale" is not nothing, and on a monitor the difference
  between those two is the whole product.
- **Confidence is derived, never asserted.** It is the share of the destruction we
  could judge: the proportion coverage the verdict rests on, or 1 where a declared
  limit decided it, because the customer supplied that number and nothing was
  estimated.
- **The evidence survives whole.** A composite flattens the checks into one
  weight, and the three states a check distinguishes — matched, did not match,
  could not run — collapse together. Passing them through means the platform can
  still tell "we checked and it was not a reload" from "we could not check".

We never emit LOW or CRITICAL. CRITICAL because one capability cannot justify the
top of a five-rung ladder shared with detectors we do not have; LOW because
nothing we produce sits between "could not judge" and "a discriminator matched
only partially".

### 12.3.1 The discriminators become attributes, not vetoes

This looks like discarding the discriminator work. It is the opposite: the same
measurements ship, and they carry strictly more information than a veto did.

The clearest case is the delete-then-refill discriminator. Measured on
`mix-02-gradual-onset` — `RefillRatio=0.932`, `UnrefilledRelations=[]`,
`public.invoices rows=383 refilled=true` — it **suppresses a 95.8% deletion in
which nothing was refilled**. A real attack, silenced, because ordinary traffic
inserted unrelated rows while it happened. As a veto that is a missed detection. As
an attribute it reads:

    refill by count 0.932, refill by identity 0.000,
    deleted keys 1-3342, inserted keys 500000-500478 — disjoint

Same measurement, nothing lost, and the decision moves to a layer that can see
more than one signal at a time.

### 12.3.2 Precision is delegated, and the machinery exists

Emitting on every destructive transaction means emitting on every nightly purge.
That is a real property and it is not a hope: the platform already has both halves
of the answer.

- `SuppressionRepository` stores rules with conditions, per-detector scoping and
  expiry, evaluated before an incident is created.
- `IncidentRepository.find_open(actor, source_db, category)` folds repeated
  signals from the same actor and category into one open incident rather than
  thousands.

So a nightly purge produces one incident that stays open until somebody suppresses
it once — not a wall of alerts. **Quell's precision is delegated to machinery that
is already running**, which is a statement of fact rather than an assumption.

### 12.3.3 What this dissolves

| previously open | effect |
|---|---|
| refill discriminator suppresses a real deletion | dissolved — it becomes an attribute |
| a stale table size turns a total deletion into "no finding" | the fatal mode goes; uncertainty becomes a flag on the signal, not silence |
| quantisation measured on an isolated job | downgraded — an attribute, not a gate |
| corpus cascade shape | downgraded — less corpus tuning is required when nothing is being tuned to a threshold |

The boundary question is unaffected: no rule reading destructive volume separates
the largest legitimate event from the smallest attack, and that remains true. In
this shape it is far less painful, because "we cannot say precisely when it began"
is an honest attribute rather than a failed exit gate.

## 12.8 Content analysis, and why it is a separate step

The overwrite detector cannot separate a migration from an attack by volume:
from the write-ahead log, a release rewriting 412,000 rows and an attacker
encrypting the same rows are the same evidence. The customer's declared ceiling
is one way out and needs somebody to have configured it. Reading the values is
the other, and it is the only one that works on the first day.

Quell does not read them. `cmd/quell-classify` gathers what a window wrote and
leaves it where an analyser can read it; the analyser's verdict comes back as a
file and `quell -encryption` treats it as recorded evidence. The decision path
holds no network connection, so the same evidence still produces the same
finding, and a finding stays defensible months later. Table sizes are handled
exactly this way and for exactly this reason.

**The analyser is ED, built from the commit this repository pins.** The
contract is ED's proto (`elastio/ed`, `protos/encryption_detector.proto`) and
nothing else: `internal/ed` makes the `EncryptionDetector.AnalyzeFile` call that
`omen` makes through `ed-client`, against ED's own gRPC server. The earlier
stand-in imported ED's Python modules from a local checkout, an internal layout
ED has since replaced with a native engine, and it ran on one machine.

Four choices follow, each for a reason:

- **Built here, from a pinned commit, the way the data plane builds it.**
  `elastio/elastio` pins an ED commit (`docker/elastio-ed/ed.commit`) and builds
  `8ball` from it for amd64 and arm64 into `elastio-bg-job`. Quell pins ED as a
  submodule, `third_party/ed`: first at the same commit (`624e66b`, 2026-09-29),
  then at `ce003e0` (2026-10-01), which binds ED's metrics port to `--host`, and
  `release-agent.yml` builds ED's own Dockerfile from it for both platforms,
  each on a native runner rather than under emulation, as
  `elastio-database-monitoring-ed:<commit>`. ED's team also publishes
  `elastio-ed-server`, but for amd64 only -- a gap in its publishing workflow,
  not in ED, which builds and passes the contract tests natively on arm64 --
  and the agent's Fargate task is ARM64. Their Rust engine,
  `elastio-ed-rusted`, is published for both and passes the same contract
  tests, but ED calls it pre-production; it is the image to switch to when
  that changes.
- **Kept current by Dependabot, tested before it moves.** A pinned commit goes
  stale unless something moves it: `omen`'s pin was two commits behind ED's
  master on 2026-09-29. Dependabot's `gitsubmodule` updater proposes each new
  ED commit as a pull request, and CI builds that ED and runs the contract
  tests against it before it can merge. `elastio/ed` is private, so CI fetches
  it with the `elastio-read-app` token `elastio/elastio` uses for the same
  source, and a plain clone never needs it.
- **No gRPC library.** Quell carries one dependency deliberately. Three small
  messages are encoded by hand over the standard library's unencrypted HTTP/2.
  What that costs is that a change to ED's proto is not a compile error -- so
  `internal/ed`'s contract test runs against the pinned ED on every pull
  request and nightly, and a contract change fails there.
- **Shared paths.** ED reads a file by its path on *its own* filesystem, so the
  directory holding the values is mounted into ED at the same path. A file ED
  cannot see comes back `FILE_NOT_FOUND`; `quell-ask-ed` treats that as a
  deployment fault and writes no verdict file, rather than one with a hole in
  it, and the agent judges that window without a verdict.

The size floor is sent as ED's `cs_threshold` (2 KB; ED's own default is 8 KB).
Measured against the image: 3,000 random bytes are `NOT_TESTABLE` without it and
`ENCRYPTED` with it.

**Two gates, cheapest first.** The relation was rewritten in place, and one
column accumulated at least 2 KB. The second is not a policy number: below
roughly 2 KB an analyser answers "not enough data" whatever it is given, so a
smaller blob spends a customer's data on an answer that cannot arrive.

**It raises and never silences.** An analyser reporting nothing encrypted is not
evidence that a window was harmless -- overwriting every row with one word
destroys a database and is correctly not encryption -- so only ENCRYPTED is
carried into the rule stage at all. This is the same rule the declared ceilings
follow, and for the same reason.

### 12.8.1 Three encodings that hide the content, all found by measuring

None of these is visible from reading code, and each one silently costs the
detection it was built for.

| what arrives | why it hides | measured |
|---|---|---|
| `\xHEX` | PostgreSQL renders a binary column that way, and Quell renders any non-UTF-8 value that way. Sixteen symbols read as *less* random than prose | 200 KB of ciphertext: **not encrypted** at 80.5%; decoded, **encrypted** at 99.97% |
| base64 padding | `=` lands at a fixed stride once values are concatenated, and pattern tests correctly call that regular | 5,000 encrypted names: **not encrypted**, at 100.65% entropy |
| base64 line wrapping | `encode(bytea,'base64')` wraps at 76 characters, as every MIME encoder does; a decoder that does not expect the break rejects real ciphertext | the same column, still **not encrypted**, until the break was stripped |

So values are decoded before they are sent, under guards strict enough that a
wrong decode is the greater risk: a value must be long enough, a whole number of
base64 groups, drawn only from the alphabet, and it must round-trip. Measured:
that rejects all 4,000 values of a fixed-width identifier column that is base64
by accident, and a column that genuinely is base64 of readable text reads
not-encrypted before and after decoding.

**One more thing the shape decides.** Ask about whole rows and the answer is
always no: the untouched columns dilute the signal past recognition, measured at
every mixture up to 90% of the row encrypted. Ask per column and the same data
comes back encrypted. The row key is skipped -- ciphertext in a key would be a
different row, not a rewritten one -- and the sample is taken at a stride across
the window rather than from the front, because an analyser reads a bounded
prefix and an attacker who leaves the first rows alone would otherwise be
invisible.

## 12.4 The one hard dependency: transaction boundary

`DBWatchEvent` **has** a `transaction_id` field. It is assigned by nothing: the
declaration at `models.py:101` is the only occurrence of the name in the whole
source tree, so every event ever published carries `null`.

The field being present and dead rather than absent is the same distinction as
the one drawn for `actor` below, and it is worth the same care — the earlier
version of this section said the event "has no transaction identity", which is
the looser and wrong version of the finding. It also *reduces* the work: the
field already exists in the model and in the wire format, so the connector has
to start setting it, not the schema start carrying it.

Quell's evidence model is transaction-shaped throughout. An envelope **is** one
committed transaction; `LogicalID` is `source:lineage:commit_ordinal`; idempotency
and exactly-once rest on it; and every feature is computed per transaction, so
batching shape, modal share and refill-within-window mean nothing over loose rows.

The connector already sees the boundary and throws it away. In
`connectors/postgres.py`:

```python
for line in payload.splitlines():
    line = line.strip()
    if not line or line.startswith("BEGIN") or line.startswith("COMMIT"):
        continue
```

`test_decoding` emits `BEGIN 900` and `COMMIT 900 (at 2026-08-20 12:23:36.111284+00)`
— the transaction id and the commit timestamp, which is the field `DBWatchEvent`
lacks. Its `timestamp` is receipt time, not commit time, and the two differ.

Required on the event: **`commit_position` and `commit_time` added**, and
**`transaction_id` populated.** Two fields, not three.

**And a way to know the transaction arrived whole.** A transaction id alone lets
the reassembler group rows; it does not let it know whether it has all of them.

This section first specified an explicit opening event — refuse a transaction that
was not seen to open. Implementing it showed that rule is **not enough**. It
catches a transaction whose *front* was removed, which is what `MAXLEN` does. A
stranded pending batch (§12.6.2) removes a contiguous run from wherever the
consumer happened to die, so a transaction can lose its middle or its tail and
still open perfectly.

So each event carries **`tx_seq`**, its index within the transaction from zero,
and the final one is marked **`tx_last`**. A transaction is emitted only when its
indices run `0..n` with no gap and the event at `n` is marked final. One integer
and one boolean, checked in one place, catching loss at the front, in the middle
and at the end alike — and it needs no extra events on the wire, where an opening
marker would have added one per transaction.

Anything short of that is refused rather than emitted (`bus.ErrIncomplete`), and
the unclosed transactions stay countable through `Pending()` rather than being
held quietly. Same posture as `internal/capture` rejecting a change that fails the
evidence contract, and for the same reason: **a partial transaction is not a small
transaction. It is a measurement of what survived**, and every share and rate
computed from it would look entirely reasonable.

**And an identity to group by, which is not the transaction id.** This is where
the first implementation was wrong, and the way it was wrong is worth keeping.

`evidence.Envelope` says plainly that `TransactionRef` "is evidence, not
identity: PostgreSQL xids are 32-bit and wrap". The reassembler keyed on it
anyway. Measured with one consumer reading one bus — rather than a fresh
reassembler per transaction, which is what the tests did and why they saw
nothing:

| keyed on | transactions | rows |
|---|---|---|
| the transaction id alone | 300 of 1561 | 2810 of 36353 |
| source + lineage + id | 1540 of 1561 | 35470 of 36353 |
| source + lineage + **commit ordinal** | 1561 of 1561 | 36353 of 36353 |

In the first two, **no error was raised and `Pending()` read zero.** The middle
row is the trap: adding the source and the lineage looks like the fix, and still
destroys 21 transactions in silence, because a stream reuses an xid — the exact
thing the evidence model warns about.

The right key was already written down: the logical id is
`source:lineage:commit_ordinal`. Identity was defined; the reassembler simply
did not use the definition.

Implemented in `internal/bus`, and measured against the whole recorded corpus:

    1561 transactions, 36353 row changes survived encode -> JSON -> reassemble

byte-identical after re-encoding, with the reassembled envelopes revalidated and
no field held back. `begin` is carried although nothing in features, rules,
boundary or enrich reads it, because `evidence.Validate` does — it rejects a
commit preceding its own begin, and dropping the field would not fail that check,
it would make it pass vacuously for everything off the bus.

## 12.5 What the connector gives up, and what it gives

The connector's docstring says "pgoutput plugin"; the code parses `test_decoding`
text with a regular expression, and `dbwatch.yaml.example` defaults to
`plugin: test_decoding`.

Text decoding cannot distinguish a column that is absent from one holding SQL NULL,
which is a distinction Quell's three-state contract depends on. Quell's own binary
decoder does not have that limitation and refuses any message it cannot fully
consume.

This used to conclude that the connector was a fidelity *trade*, deliberately
taken, and best left alone until something needed it. Measuring it says otherwise
— see §12.5.1. It is not a trade, and what it costs is not what this paragraph
guessed.

**The exchange this section used to claim does not exist.** It said the connector
gives `actor` — username, client address, application name — in return. Measured:

```python
actor=Actor(username=self._config.username),   # connectors/postgres.py:203
```

That is the *replication connection's own configured username*, the same constant
string on every event the connector will ever emit. `client_ip` and
`application_name` are never assigned anywhere. It does not identify who did
anything.

The reason is stated correctly one paragraph above and was then contradicted: the
replication protocol does not carry the acting role, and nothing else supplies it.
The connector reads that same protocol, so it cannot know the actor either. Quell's
own corpus measurement stands — the `actor` object is present on all 1,561
envelopes with every field null, **0 of 1,561** carrying a username — but the
connector does not improve on it.

This matters because the missing benefit was the *justification* for accepting a
text decoder. With it removed, §12.5.1 is the whole picture, and it is worse than
a trade.

**It also decides how attribution crosses the bus**, in both directions, and both
were wrong before they were measured:

*Outward.* The platform's `Actor.username` is a plain `str` with a default, not
an optional. Quell's actor is unobserved, so it sent `null` — and the platform
rejected **35,953 of 35,953** real events. The premise this was built on ("unknown
fields are accepted and ignored") is true and was verified; the conclusion drawn
from it ("an extended event is safe on the platform's bus") is not implied by it
and was false. Quell now writes the platform's own `"unknown"` sentinel there and
`scripts/probe-dbwatch-bus.sh` §12.5.2 runs real events through the real model,
because that is the check that was missing.

*Inward.* Reading that same field back would be worse. The connector fills it
with the replication connection's own configured username — the one thing
`evidence.Actor` says the field must never hold — and `Validate` cannot tell a
fabricated attribution from a real one. **Fabrication is worse than loss**, so
attribution travels in `quell_actor`, where nil still means not observed, and a
producer that sets nothing is read as having observed nothing.

### 12.5.1 Measured: what the text parser actually keeps

Measured against a live PostgreSQL 16 and dbwatch at commit `5c86ba6`, running the
connector's own regular expressions over real `test_decoding` output rather than
reading them.

**Every column of a multi-word type is silently dropped.** The field pattern is
`(\w+)\[\w+\]:(...)`, and `\w+` cannot match a type name containing a space.
PostgreSQL reports types by their SQL names, so this is not an edge case:

    table probe.t: INSERT: id[integer]:1 name[character varying]:'ann'
                           amount[double precision]:2.5
                           seen[timestamp without time zone]:'2026-08-21 10:00:00'

    the connector keeps: 1/4 columns  {'id': '1'}
    dropped:             name, amount, seen

`varchar`, `timestamp`, `double precision`, `character varying`, `timestamp with
time zone` — an ordinary application table loses most of its columns, with no
error to anyone. Quell's features are computed from column contents; rows shaped
like this are not evidence of anything.

The fix is one character class, `\[\w+\]` → `\[[^\]]+\]`, and it recovers 4/4
on the same line. It is not a redesign.

**SQL NULL becomes the four-character string `null`.** `note[text]:null` and
`note[text]:'null'` both reach the model as `"null"` after `.strip("'")`. This is
sharper than "cannot distinguish absent from NULL": it also merges NULL with a
text value that happens to spell it.

**An UPDATE carries no before-image**, but that one is not the connector's doing.
Under `REPLICA IDENTITY DEFAULT` the protocol itself emits only the new tuple:

    table probe.t: UPDATE: id[integer]:1 name[character varying]:'bea' ...
    table probe.t: DELETE: id[integer]:1

which is #106, and it is the same for Quell's own decoder.

**The conclusion that matters is a good one.** `DBWatchEvent` holds `change.before`
and `change.after` as JSON objects, so an absent key and a `null` value are already
distinguishable on the wire, and `before` exists for every operation. **The model
can carry Quell's evidence; the text parser destroys it before it gets there.**
Gary's architecture direction — Quell consumes the bus, so it is indifferent to the
engine — is sound as specified. What it needs is a producer that does not throw the
evidence away, which is what "the connector is ours now" buys.

### 12.5.2 Measured: can the platform read what Quell publishes?

Quell's events carry fields the platform's model does not declare. Whether that
is safe was checked the wrong way first, and the wrong way looked convincing.

**What was checked:** does `DBWatchEvent` tolerate unknown fields? It does —
`model_config` is empty, so pydantic's default `extra='ignore'` applies, and the
additions are dropped on parse.

**What was concluded:** an extended event is safe on a bus the platform's engine
also reads.

**What was true:** the platform rejected every single event.

    accepted=0  rejected=36353
      actor.username  string_type  x36353

`Actor.username` is declared `str = "unknown"`, not `str | None`. Quell's actor is
unobserved on every envelope in the corpus, so `"username": null` went out, and a
null is not a string. The premise was verified against the model and the
conclusion was never tested against an event.

Fixed by separating the two directions (§12.5), and now checked by running real
encoded events through the platform's own model rather than reasoning about it:

    12.5.2  the platform parsing Quell's own events
        accepted 36353, rejected 0, of 36353 real encoded events
        additions the platform ignores: commit_ordinal, commit_position,
          commit_time, quell_begin_ordinal, quell_begin_position, quell_key,
          quell_lineage, quell_schema_version, tx_last, tx_seq

Run it with `scripts/probe-dbwatch-bus.sh`. The lesson generalises past this
field: **a verified premise is not a verified conclusion**, and the cheapest way
to tell them apart is to run the real thing through the real thing.

## 12.6 Verified properties of the bus

Three properties everything above depends on. Each was checked rather than assumed.

### 12.6.1 Ordering — holds, with a deployment condition

Redis Streams are ordered by entry id and `XREADGROUP >` delivers in that order;
the stream key is per source, which is the granularity `Source` requires. Verified
against a live Redis:

    wrote 1..8, delivered order: 1 2 3 4 5 6 7 8

**Condition:** Quell must use its own consumer group with a single consumer. A
consumer group distributes entries across its consumers, so two Quell replicas
would each receive a subset and neither would see commit order. `Source`'s contract
says ordering "is part of the contract, not an accident of implementation" — this
is how that contract is met, and it is a deployment constraint rather than a
property of the bus.

**And its mirror, on the other end: one producer per stream.** A reassembler emits
a transaction when its *last* event arrives, so what comes out is completion
order. That equals commit order exactly while one producer publishes one
transaction at a time, and stops the moment two share a stream — a short
transaction that started later can finish first.

`internal/source/dbwatch` does not assume the condition holds. It tracks the last
commit position **per stream** and counts any transaction that completes behind
it, because a window computed over a shuffled stream is wrong in a way nothing
downstream can detect. `Disordered()` being non-zero means the condition is being
broken, not that Quell malfunctioned.

Per stream, not globally, and that distinction was not free: a commit position is
only meaningful within one source and lineage, and comparing across them read an
ordinary move to the next stream as a transaction going backwards. On the corpus —
24 scenarios, each starting low — the global version reported **21 disordered
transactions on a stream that was in perfect order**. The same mistake as keying
reassembly on the transaction id, in a second place.

### 12.6.2 Delivery — at-most-once across a restart, with a bounded stream

The acknowledgement *ordering* is right. In `bus/redis_streams.py`:

```python
event = DBWatchEvent.model_validate_json(fields["data"])
yield event
await client.xack(stream_key, group, msg_id)
```

The generator suspends at `yield`, so the acknowledgement fires only when the
consumer returns for the next entry — after processing.

**What this section used to say next was the opposite of the truth.** It said a
consumer that dies mid-processing leaves the entry pending "and it is redelivered",
and that idempotency therefore made redelivery free. Nothing in the platform ever
reclaims a pending entry: there is no `XAUTOCLAIM`, no `XPENDING` sweep, and the
read is `{stream_key: ">"}`, which returns only entries never delivered to anyone.
A restart resumes at new entries and steps over everything stranded.

Run against a live Redis 7.4 using the platform's own `RedisStreamsBus`, publishing
three events and killing the consumer while it processed the second:

    first consumer saw:    ['e1', 'e2']
    pending after death:   ['e2', 'e3']
    restarted consumer:    []
    e2 redelivered?        NO — lost

Note `e3`. **It was never delivered to the consumer at all, and it is lost too.**
`XREADGROUP` is called with `count=100`, and every entry in a batch enters the
pending list the moment it is read, whether or not the generator ever yields it.
So the loss window on a restart is the read batch — up to 100 events — rather than
the one event in hand.

For Quell this is the same class as everything in §12.6.4, arriving from upstream:
evidence can disappear without anyone being told. The response is not to trust the
bus for continuity. It is why the reassembler must require an explicit transaction
opening before it will emit a transaction — see §12.4 — because that one rule turns
both stranded entries *and* silent `MAXLEN` trimming from invisible data loss into
a transaction Quell refuses out loud.

**The stream is capped**, and this is the part with teeth:

```python
await client.xadd(key, {...}, maxlen=100_000, approximate=True)
```

Verified:

    wrote 20 entries with MAXLEN 5 -> stream length 5
    surviving values: 16 17 18 19 20

Entries 1-15 were removed with no error to anyone. A consumer more than roughly
100,000 events behind loses data silently. This is the same shape as write-ahead
log retention on the database side, which `internal/retention` exists to watch,
and it deserves the same treatment here.

The in-process `MemoryBus` is an `asyncio.Queue` with `maxsize=10_000`. It blocks
when full rather than dropping, so it applies backpressure — and it dies with the
process.

### 12.6.2.1 Refusals are counted, never terminal

`source.Source` says a send on its error channel is terminal. A transaction that
did not arrive whole must therefore NOT go there: stranding and trimming are the
bus's measured, expected behaviour, and ending monitoring because one transaction
arrived in pieces would convert upstream loss into a detector that stops — which
is worse than the loss it is reacting to.

So `internal/source/dbwatch` refuses the transaction, counts it, logs it, and
keeps reading. `Refused()`, `Disordered()`, `Pending()` and `Abandoned()` are on
the type so a supervisor can alarm on them. The counters exist because a partial
transaction dropped without a count is indistinguishable from one that never
existed.

### 12.6.2.2 Two of these are fixed rather than inherited

`internal/bus`'s Redis transport does not reproduce the platform's two loss paths.

**The group is created at `"0"`, not `"$"`.** A group created at the tail sees only
entries published after it first exists, so a workload started before the consumer
is invisible — silently, with the consumer reporting a healthy empty stream. `"0"`
applies at creation only, so the first start reads what the stream still holds and
later starts resume where the group left off.

That claim is a live test, and it needed one more thing to mean anything: **the
test must delete the stream first.** A consumer group survives between runs, so
`XGroupCreateMkStream` returns `BUSYGROUP` on the second run and the position
argument is ignored entirely. The first version passed just as happily with the
group created at `"$"` — the very defect it exists to catch. Against a clean
stream the same test times out at *0 of 3 events*.

**Stranded entries are reclaimed on startup** (`XAUTOCLAIM`), so a consumer that
died does not abandon its read batch permanently — issue #116, fixed on Quell's
side of the boundary rather than waiting for the platform's.

**The read batch is 32, not 100.** A whole batch enters the pending list the
moment it is read, so the batch size *is* the loss window on a crash. 100 was not
chosen with that in mind; 32 is.

**What is not fixed: the acknowledgement is still early.** An entry is acked once
handed to the reader, not once its evidence is durable. That is deliberate — there
is nowhere durable to have put it in the path as wired. A durable ledger now
exists (`ledger.OpenFile`, #102) and the live path must use it; until the
consumer holds one, an ack
waiting on durability would wait for something that does not exist. Tightening it
is a follow-up to #102, not a thing to do before it.

### 12.6.3 The slot acknowledgement — inherited, and early

In `connectors/postgres.py`:

```python
def _consume(msg):
    events = self._parse_test_decoding(str(payload))
    for ev in events:
        asyncio.run_coroutine_threadsafe(queue.put(ev), loop)
    msg.cursor.send_feedback(flush_lsn=msg.data_start)
```

`send_feedback` tells PostgreSQL it may release that write-ahead log. It fires the
moment the events are placed on an in-process queue — before the bus, before Quell,
before anything durable. `acknowledge()` on the connector is a no-op that says so.

So evidence can be released before it is stored, and Quell cannot prevent it
because the acknowledgement happens upstream. This is recorded as an inherited
property, not a defect of this integration.

### 12.6.4 The same defect, three times, in three implementations

Worth recording as observed fact rather than principle.

| implementation | acknowledges | before |
|---|---|---|
| dbwatch Python connector | the PostgreSQL slot | events reach the bus |
| dbwatch-go bus | the Redis Streams entry | the consumer processes it |
| Quell | the replication position | a durable ledger exists |

Nobody arrived at this through carelessness. The safe ordering requires a
durability confirmation to travel backwards against the flow of data, and every
natural way to write the code acknowledges forwards. That is the argument for
`internal/pipeline`'s invariant costing what it costs, and it is the reason
relying on the in-memory ledger was a defect rather than a simplification.
`ledger.OpenFile` closed that one (#102); the two upstream rows remain.

## 12.7 Deferred, deliberately

- ~~Converting the PostgreSQL connector to Quell's binary decoder. Later, when
  fidelity or the acknowledgement ordering earns it.~~ **Earned** — §12.5.1 measured
  the text parser keeping 1 of 4 columns on an ordinary table. The producer has to
  change before the bus can carry evidence; whether that is a repaired regex or
  Quell's own decoder is a scope question, not a fidelity one.
- Migrating the platform's existing detectors into Quell.
- A durable ledger, reconnection, automatic table-size sampling, and the boundary
  estimator. Each is filed, and none blocks this integration.

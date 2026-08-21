# Integration: Quell inside the dbwatch platform

Quell does not run alone. It is the detection stage inside the dbwatch platform,
reading from that platform's event bus and emitting signals back into its scoring
and incident path.

This document records the shape, the decisions behind it, and — because several
of them were checked rather than assumed — what was verified and how.

## 12 The shape

```
   PostgreSQL (5435)                         MySQL (3307)
        │                                         │
        │ logical replication                     │ binlog
        │                                         │
  ┌─────▼─────────────────────────────────────────▼──────────────────────┐
  │  CDC CONNECTOR LAYER            ── owns slots, owns ACK               │
  │  • normalises wire events → DBWatchEvent                              │
  │  • NEEDED: transaction_id, commit_position, commit_time               │
  │  • existing: actor, target, change, raw_offset, source_db_type        │
  └───────────────────────────────┬──────────────────────────────────────┘
                                  │ DBWatchEvent
  ┌───────────────────────────────▼──────────────────────────────────────┐
  │  EVENT BUS — MemoryBus (dev) / RedisBus (Redis Streams)               │
  │  topic per source: dbwatch:events:<db_id>                             │
  └──┬──────────────────┬─────────────────────────────┬──────────────────┘
     │                  │                             │
┌────▼──────┐  ┌────────▼────────┐   ┌────────────────▼──────────────────┐
│Behavioral │  │ Storage         │   │  QUELL                             │
│Profiler   │  │ Incident/Signal │   │                                    │
└───────────┘  └─────────────────┘   │  internal/source/dbwatch           │
                                     │    subscribe, group by transaction,│
                                     │    emit evidence.Envelope          │
                                     │    (Source, NOT Checkpointer)      │
                                     │  ══ engine-neutral above here ══   │
                                     │  ledger ─► enrich ─► features      │
                                     │         ─► rules (DESCRIBE only)   │
                                     └────────────────┬───────────────────┘
                                                      │ Signal
                                                      │ (evidence + attributes,
                                                      │  never silence)
                              ┌───────────────────────▼──────────────┐
                              │  Scoring Engine → Incident Manager   │
                              │  + attack events from the recovery   │
                              │    side  ◄── the fusion              │
                              └──────────────────────────────────────┘
```

### 12.1 Why the bus rather than the database

Quell could read PostgreSQL directly — it has a binary `pgoutput` decoder that is
better than the connector's text parsing (§12.5). It reads the bus anyway, and the
reason is stated in `internal/source/source.go`:

> Everything above this line is engine-neutral: it reads `evidence.Envelope` and
> nothing else. Everything below it is engine-specific and confined to one package
> per engine.

The bus **is** that boundary, already built and already normalising two engines.
Reading it makes `internal/source/dbwatch` the third implementation of `Source`,
after the fixture replayer and the live PostgreSQL decoder, and no code above the
source boundary changes. MySQL arrives for free.

`DBWatchEvent` carries `source_db_type`, so a rule that genuinely needs to know
which engine produced an event can ask. Engine-neutral is the default, not a
restriction.

### 12.2 Quell implements Source and NOT Checkpointer

`internal/source` separates the two deliberately:

> It is deliberately separate from `Source`: a fixture source has no checkpoint to
> keep, and forcing one on it would be a method that exists only to return nil.

A bus subscriber is exactly that case. The connector owns the replication slot and
acknowledges it; Quell stores evidence and acknowledges nothing. `pipeline.New`
already models this — `ack` is nil for sources with nothing to acknowledge — so
this required no change to the pipeline at all.

The consequence is honest and stated: **Quell's completeness guarantee is capped
by the connector's.** See §12.6.

## 12.3 Quell emits signals, never silence

This is the decision that shapes everything else.

Quell describes; it does not decide. Every destructive transaction produces a
signal carrying what was destroyed and every attribute that might bear on whether
it matters. There is no threshold that converts a finding into nothing, and no
suppressor that withholds one.

*Illustrative of the target output — the row count, position and time are from a
real end-to-end run against a live server; the actor is shown as it will be
populated once events arrive from the connector, since Quell cannot supply it
today (§12.5).*

    public.orders — 4,902 rows deleted in one transaction at 21:00:00 UTC,
    position 22/CC29CDE0, actor app_user@10.0.0.14.
    Proportion 100% (size known). Refill by count 0.00, by identity 0.00.
    Keys contiguous 1-4902. Not matched to any declared job.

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

**And an explicit opening.** A transaction id alone lets the reassembler group
rows; it does not let it know whether it has all of them. The bus loses events in
two ways that leave no trace — a stranded pending entry (§12.6.2) and a silent
`MAXLEN` trim (§12.6.2) — and both remove events from the *front* of a stream, so
what survives is the tail of a transaction: rows, then a commit, with the opening
gone.

So the rule is: **a transaction that was not seen to open is refused, not
emitted.** One check, both failure modes, and it converts invisible data loss into
a transaction Quell declines out loud — which is the same posture as
`internal/capture` rejecting a change that fails the evidence contract, and for the
same reason. A partial transaction is not a small transaction; it is a measurement
of what survived.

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
`internal/pipeline`'s invariant costing what it costs, and it is the reason the
in-memory ledger is a defect rather than a simplification.

## 12.7 Deferred, deliberately

- ~~Converting the PostgreSQL connector to Quell's binary decoder. Later, when
  fidelity or the acknowledgement ordering earns it.~~ **Earned** — §12.5.1 measured
  the text parser keeping 1 of 4 columns on an ordinary table. The producer has to
  change before the bus can carry evidence; whether that is a repaired regex or
  Quell's own decoder is a scope question, not a fidelity one.
- Migrating the platform's existing detectors into Quell.
- A durable ledger, reconnection, automatic table-size sampling, and the boundary
  estimator. Each is filed, and none blocks this integration.

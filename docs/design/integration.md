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

`DBWatchEvent` today has no transaction identity. It carries `session_id`, which
correlates a session, and `raw_offset`, which is a position — neither delimits a
transaction.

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

Required on the event: **`transaction_id`, `commit_position`, `commit_time`.**

## 12.5 What the connector gives up, and what it gives

The connector's docstring says "pgoutput plugin"; the code parses `test_decoding`
text with a regular expression, and `dbwatch.yaml.example` defaults to
`plugin: test_decoding`.

Text decoding cannot distinguish a column that is absent from one holding SQL NULL,
which is a distinction Quell's three-state contract depends on. Quell's own binary
decoder does not have that limitation and refuses any message it cannot fully
consume. Using the connector is therefore a fidelity trade, taken deliberately:
converting it is work that does not serve the demo, and is best left until
something needs it.

What the connector gives in exchange is real, and Quell has never had it:
**`actor`** — username, client address, application name.

Quell has the field and has never populated it. Measured across the corpus: the
`actor` object is present on all 1,561 envelopes and every field inside it is null
— `{"username": null, "client_addr": null, "application": null}` — with **0 of
1,561** carrying a username. The same holds for envelopes produced from a live
stream, because the replication protocol does not carry the acting role and
nothing else supplies it.

(Stated precisely because the looser version — "actor is null" — is wrong: the
object exists, its contents do not.)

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

### 12.6.2 Delivery — at-least-once, with a bounded stream

The Python bus acknowledges correctly. In `bus/redis_streams.py`:

```python
event = DBWatchEvent.model_validate_json(fields["data"])
yield event
await client.xack(stream_key, group, msg_id)
```

The generator suspends at `yield`, so the acknowledgement fires only when the
consumer returns for the next entry — after processing. A consumer that dies
mid-processing leaves the entry pending and it is redelivered. The ledger is
idempotent, so redelivery costs nothing.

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

- Converting the PostgreSQL connector to Quell's binary decoder. Later, when
  fidelity or the acknowledgement ordering earns it.
- Migrating the platform's existing detectors into Quell.
- A durable ledger, reconnection, automatic table-size sampling, and the boundary
  estimator. Each is filed, and none blocks this integration.

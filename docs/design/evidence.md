# Evidence: the transaction envelope and the ledger

The contract every later stage reads, and the durable record behind it.

Sections keep their original numbers so that references from the code and
from the other documents keep resolving. See [`../MVP-DESIGN.md`](../MVP-DESIGN.md) for the spine.

---

### 6.0 Decoding: pgoutput, and why it replaces the text plugin

`internal/pgoutput` decodes PostgreSQL's native logical replication protocol. It
is the production decode path; `internal/capture` is a measurement instrument
built on the textual `test_decoding` plugin, and it goes away.

**The grammar was measured, not read from documentation.** Every message shape
comes from bytes captured off a live PostgreSQL 15 and committed as
`testdata/pgoutput/capture.hex` — 23 messages covering all seven types the MVP
needs. The prototype this project replaces requested `pgoutput` and fed its bytes
to a text parser, and nobody noticed for months; writing a decoder from a
specification would repeat that class of error one level down.

**Two things the text plugin cannot give, and both were costing us.**

The Relation message carries a **per-column key flag** and the relation's replica
identity. Read off the capture:

```text
qw.events      replica identity 'd'   key columns [id]
qw.cart_items  replica identity 'd'   key columns [cart_id sku]
qw.sessions    replica identity 'd'   key columns [id]
```

`test_decoding` marks no column as the key, which forced an inference from the
column being named `id` — silently wrong on any table where it is not, and unable
to express a composite key at all. Both are read directly here, which is what
retires that inference rather than fixing it.

And a commit timestamp arrives as a fixed-width integer of microseconds since
2000-01-01, rather than a string rendered in the server's timezone.

**From messages to envelopes.** `Stream` holds the relation cache and assembles
transactions. It exists because the protocol is stateful in a way the envelope
contract is not: Insert, Update, Delete and Truncate carry a relation OID and
nothing else, so a decoder that does not retain the Relation messages preceding
them cannot name a table at all. Run over the committed capture: **5
transactions, 10 changes, 0 rejected by the evidence contract**, with 3 deletes
carrying a single-column key and 4 carrying a composite one.

Four things it refuses rather than guesses, because each would produce a record
that reads as evidence and is not:

- **A change whose relation was never defined.** The stream was joined mid-flight
  or messages were lost; either way the change cannot be named, and an unnamed
  change is a gap.
- **A nested BEGIN, or a COMMIT with nothing open.** Silently starting a new
  transaction would discard everything already collected.
- **An incomplete key.** A partial key identifies the wrong row, so the columns
  that happened to arrive are worse than none.
- **A key tuple read as an old row.** A key tuple has one slot per column with
  the non-key ones sent as NULL; those are placeholders for what was not
  transmitted, not values the row held. Recording them as the old row asserts it
  was mostly empty — and taking the whole tuple as the key reported a
  three-column key on a table keyed on one, which is the confusion this protocol
  was adopted to remove.

**Every message must be fully consumed, and this was the decoder's most serious
defect.** There was no check that decoding reached the end of a message, and one
corrupt byte therefore produced valid, accepted, *wrong* evidence:

- a `TRUNCATE` whose relation count is corrupted from 1 to 0 emptied a table and
  recorded **zero changes**, in an envelope that passed `Validate`
- an `UPDATE` with its tuple-kind byte flipped from `'K'` to `'N'` made the
  decoder read the **old** tuple as the new one, discard the real new tuple, and
  emit a key-tuple NULL placeholder as an asserted SQL NULL

Measured before the fix: appending garbage to a captured message was accepted 920
times out of 920. The rule is already stated one layer up for the envelope wire
format — *"nothing may follow the object on a line"* — and was simply absent from
the decoder beneath it. Trailing bytes are now an error: a message the decoder
does not fully understand is a message it has not decoded.

**A user-defined type does not stop the stream.** Measured on a live PostgreSQL
15: adding one `enum` column made the stream emit `B, Y, R, I, C`, and the
decoder errored on the `Y`. PostgreSQL sends a `Type` message before the Relation
message for every column of a user-defined type — an enum, a domain, a composite,
or anything from an extension such as `citext` or PostGIS. A single `status`
column would have stopped the production decode path. All three non-change
messages of protocol version 1 (`Type`, `Origin`, `Message`) now decode and are
ignored by the stream; genuinely unknown types remain an error, because a
protocol this decoder does not understand is one it must not pretend to.

**The source, and the one irreversible act.** `pgoutput.Source` implements both
`source.Source` and `source.Checkpointer`, and keeping them separate is the whole
safety property. Streaming emits evidence and **never** tells the server it may
release WAL. Only `Acknowledge` does that, and only the pipeline calls it, after
the ledger has durably accepted what was emitted.

Two acknowledgements are refused, and both prevent permanent loss rather than
untidiness:

- **Past what was emitted.** Releasing WAL for transactions nobody has seen
  leaves a gap that is silent and — unlike almost every other defect here —
  cannot be repaired afterwards, because the WAL is gone.
- **Backwards.** PostgreSQL would ignore it, but a caller that believes it has
  rewound is mistaken about what is retained, and silence would confirm the
  mistake. Re-acknowledging the *same* position is a no-op rather than an error:
  a pipeline retrying after a crash should not be punished for it.

A failed confirmation does not advance the record of what is confirmed. If it
did, the next acknowledgement would skip the position the server never heard, and
the retained WAL would be shorter than we believe.

The connection sits behind a `Transport` interface. That keeps the source
testable without a database — the same reason M1 and M2 need none — and keeps the
PostgreSQL driver decision out of everything above it.

#### The live transport, and the driver decision

`internal/replication` fills that seam and is the only package in the tree that
opens a socket. It is built on **`pgx/v5/pgconn` alone** — not `pglogrepl`, not
`lib/pq`.

Two candidates were eliminated by measurement rather than preference.

**`lib/pq` cannot drive a replication connection.** Its own source flags the gap
at `conn.go:1227` — `// w.string("replication") // Sent by libpq, but we don't
support that.` — and `CopyBothResponse` is never dispatched anywhere in the
package. *Drive*, not *open*: unknown connection-string parameters are passed
through to the startup packet, so `replication=database` does reach the server.
What lib/pq cannot do is speak the protocol that follows. The first version of
this paragraph said "cannot open", which is a stronger claim than the evidence
supports, and review caught it.

And hand-rolling the whole client means implementing **SCRAM-SHA-256** ourselves,
in a security product, to avoid a dependency.

`pglogrepl` is the purpose-built library and would have saved roughly a day.
Measured, it costs two extra modules (`pglogrepl` and `pgio`), pulls
`golang.org/x/text` from v0.29.0 to v0.35.0, and adds **1,891 lines** of compiled
library — `message.go` 720, `messageV2.go` 326, `pglogrepl.go` 845.

*(An earlier version of this paragraph said "about 1,500 lines", which was wrong
by 26%. The figure came from differencing two probe programs whose import sets
were not comparable, rather than from counting the files. An adversarial review
recomputed it. A wrong number in a design document outlives the code it
describes, so the method matters as much as the result: count the thing, do not
subtract two measurements of something else.)*

Of those 1,891 lines, 1,046 — a slim majority, not "most" — are a **second
pgoutput decoder**. Fed a `Begin` message with five unknown trailing bytes it
returns `err=<nil>`. Ours refuses, and the number behind that refusal is 920
accepted out of 920 before the check existed (§6.0). Shipping two decoders in a
security product, where the laxer one is the easier import to reach for, is a
trap for whoever maintains this next.

What is written instead is small and fixed by the protocol: the
`START_REPLICATION` command, the two CopyData frame kinds, and the 34-byte
standby status update.

**One consequence, which applies to every option that was not hand-rolling.**
`pgx/v5` declares `go 1.25.0`, so taking it raises this module's minimum Go from
1.23 to 1.25. `pglogrepl` depends on `pgx`, so it carries the same requirement;
the only route that avoided it was writing SCRAM-SHA-256 ourselves. This is a
build-time constraint on contributors, not a runtime one on the deployed binary.

**The trap in it, which is the reason this subsection exists.** The stream
carries two frames. `w` is XLogData and holds a pgoutput message. `k` is a
primary keepalive, and when its reply-requested flag is set the client must
answer or the server drops the connection.

The obvious answer is the server's `walEnd`, which the keepalive helpfully
supplies. **That is the acknowledge-on-receipt defect (§6.2) re-entering through
a side door.** Replying with `walEnd` tells the server everything up to there is
durably stored, so it frees that WAL, while the ledger may hold none of it. It is
worse than the original in one respect: it fires on the server's timer, so no
test that only reads envelopes can see it, and in production it looks like a
database that was simply quiet.

A keepalive reply carries **the last position `Confirm` was given**, and zero
before there is one. Zero is not a degenerate case: the server reads it as "this
client has stored nothing", which is true, and holds the WAL.

**Answering keepalives is not enough: a busy client has to speak first.** A
reply-request keepalive travels in the same stream as the data, so the client
reaches it only after decoding and storing everything ahead of it. While a
backlog drains, nothing else is sent either. The position the agent may confirm
does not move until the server accepts a window, so `Confirm` is never called.
On blue-stack dev a 1.1 GB backlog was cut every two minutes with "terminating
walsender process due to replication timeout", and almost none of it was read
(#9).

So the connection also sends a status update on its own timer, whether or not
anything is reading. It carries the same position as a keepalive reply, the
last one confirmed and never `walEnd`, so it releases nothing. The interval is
10 s (`pg_recvlogical`'s default `--status-interval`), or a third of the
server's `wal_sender_timeout` where that is shorter. The timeout is read with
`SHOW` before `START_REPLICATION`. If a periodic update fails, `Next` returns
the error. Every status write has a deadline of one interval. A write holds the
lock `Close` needs, so a write stalled on a dead connection must not hold it
for as long as the kernel keeps the socket.

**The periodic update asks for a reply.** A walsender pings only a client that
has gone quiet, and with the timer this client never does. Once an idle slot
has confirmed everything it was sent, the server then speaks only when its log
moves: every few minutes on RDS. So a healthy stream went unheard for minutes,
and "last heard" — the one mark that separates a quiet database from a dead
stream, below — went stale. orders-uat read `degraded: nothing heard from the
server` for most of every idle stretch on 2026-10-01. The periodic update now
sets the reply-requested flag. The server answers with a keepalive that asks
nothing back, so nothing loops. `Confirm` and keepalive replies still do not
ask. The live test pins the case at the default 60 s `wal_sender_timeout`: the
server must be heard twice while its log stands still. A short timeout cannot
test it, because the interval is a third of the timeout, sent up to half again
late, which lands on the server's own ping; at 3 s the test passed with the
flag removed.

The reproduction runs against a real PostgreSQL. It sets `wal_sender_timeout`
to 2 s on its own connection, stalls the consumer for 6 s, then requires a
transaction written *after* the stall. A transaction written before it proves
nothing, for two reasons. The server reports the termination only in its own
log; it is never sent to the client. And the client's socket buffer still
delivers what arrived before the server went away. The first version of the
test read only that earlier transaction, and it passed against the broken code
while the server log showed the walsender gone two seconds in.

**Mutation testing, and what a second pass found.** The first ten mutations all
died, and that was a misleading result: they were drawn from the half of the
package the author had been thinking about. An adversarial review ran 55 and
killed 30, with every survivor clustered in three regions that had **no test at
all** — the `START_REPLICATION` handshake, `Close`, and concurrency. A refused
handshake reported as success, a `Close` that never closed the socket, and all
three mutex removals passed the suite.

Those regions now have tests, and the mutants die. Two results are worth keeping:
the lock mutants are killed by the **race detector**, not by an assertion, so
`go test -race` is load-bearing rather than decorative; and deleting the
`ctx.Err()` branch in `Next` is an **equivalent mutant** — the fallthrough wraps
the same error with `%w`, so `errors.Is` still holds and `Source` inspects the
context rather than the error. It is kept for the message a human reads, and is
deliberately not pinned by a test.

The one that matters most — answering a keepalive with `walEnd` — died in both
passes, against twelve separate attempts to make it happen.

**What is verified, and what is not.** Frame decoding, the keepalive rule, the
no-backwards rule, the 2000-epoch timestamp, the handshake, `Close` ordering,
concurrent `Next`/`Confirm`, and periodic status updates sent while nothing
reads are all tested without a database.

Opening a real connection cannot be, so one live test drives a PostgreSQL at
`wal_level=logical`, decodes the stream with the product's own decoder, and reads
the slot's `confirmed_flush_lsn` back off the server, asserting it equals **the
exact position passed to `Confirm`**.

That equality is the whole assertion, and getting it wrong is instructive. The
first version asserted only that the value was not `0/0` — and PostgreSQL sets a
non-zero `confirmed_flush_lsn` **at slot creation**, before any client connects.
Review demonstrated the hole by replacing `Confirm`'s body with `return nil`,
sending the server nothing whatsoever; the test still passed, reporting a
position the client had never produced. A green check certifying the one thing
nobody verified, in the package that decides when PostgreSQL may destroy WAL.

The test **skips** when no database is reachable, which would make a green suite
report success for work nobody ran, so CI fails unless its `PASS` line is
present.

Not verified, and stated here because there is no section that would otherwise
carry it: TLS, authentication methods other than the one the test server uses,
reconnection, and behaviour across a server restart or failover. Those belong to
the M3 fault matrix ([`../MVP-DESIGN.md`](../MVP-DESIGN.md) §10), which this
package does not yet satisfy.

#### Telling a quiet database from a dead stream

The M3 contents list "health", and the hard part of it is one ambiguity: from
every layer above the transport, **a database nobody is writing to and a stream
that has died look identical.** Both produce no envelopes. The design says a
source must report degraded rather than healthy while receiving nothing — but a
genuinely idle database legitimately sends no transactions for hours, and paging
someone for that is how a monitor gets muted.

PostgreSQL settles it, and the transport already sees the answer. A replication
connection carries **primary keepalives** whether or not there is data. So a
server that is up and a client that is connected keep one clock moving while the
other stands still:

| | last heard | last data |
|---|---|---|
| transactions arriving | moving | moving |
| **quiet database** | **moving** | still |
| **dead stream** | **still** | still |

`Conn.Liveness` reports both marks. The distinction is the whole feature; the
rest is arithmetic a caller can do.

**A third mark, for a connection that has carried no data yet.** "No data
since the connection opened" means two different things. Before the stream has
read what was written before it opened, it is a backlog. After, it is a quiet
database. `Conn.CaughtUp` is when a keepalive first reported the stream past
the end of the server's log as `IDENTIFY_SYSTEM` gave it, read before
`START_REPLICATION`. A keepalive's position is one the walsender has decoded
through, and it sends every transaction below a position before it reports
it. A server that will not say where its log ended leaves `CaughtUp` zero, and
the connection claims nothing — the behaviour from before it existed.

**What is deliberately not decided here.** What counts as degraded is a policy
question with a real cost in both directions — too tight and an idle overnight
database wakes somebody, too loose and a stream that died at 02:00 is noticed at
09:00 — and it depends on the customer's write pattern, which this package cannot
see. Callers get the two facts. This is the same split as the retention valve
above: measure here, decide there.

The agent is one such caller, and decides: past a minute of silence it reports
degraded, past two it reconnects, counting from the connection's opening when
nothing has been heard ([`agent.md`](agent.md), "A stream the server falls
silent on"). That is safe only because the connection asks for a reply on
every status update, so a healthy one is never silent that long.

Both marks are **zero** before anything arrives, rather than the connect time. A
stream that never delivered a single frame must not look freshly healthy, which
is exactly what initialising them to "now" would produce — a seeded mutation that
does that is caught.

#### Slot retention, and the field that would have made the check vacuous

A logical replication slot holds write-ahead log until the client acknowledges
it. That is the mechanism the whole design depends on — and it is also the way
this tool could take down a customer's database, because an engine that stops
consuming is indistinguishable from one that is deliberately retaining, and the
server pays for both. `design/testing.md` states the consequence plainly: a tool
that can fill a customer's `pg_wal` volume takes down their primary and never
gets installed twice.

`internal/retention` observes it. It decides **nothing** about what to do, which
is deliberate — see below.

**The measurement that shaped the design, made before any code existed.** The
obvious field is `pg_replication_slots.safe_wal_size`: PostgreSQL's own "headroom
before this slot loses data". On a stock server, with a slot holding 41 MB, it is
**NULL** — because it is only populated when `max_slot_wal_keep_size` is set, and
the default is `-1`. Setting that cap to `64MB` on the same slot, with nothing
else changed, made it report a real figure instead (477 MB).

The reproducible claim is **NULL versus populated**, not the number: the absolute
value depends on the cap and on segment alignment, and swings by tens of megabytes
between runs. The first version of this paragraph quoted "477 MB" without saying
what cap produced it, which is false precision — a figure nobody can reproduce as
stated.

A valve built on `safe_wal_size` would therefore be **vacuous on every
default-configured PostgreSQL**, reporting healthy while the volume filled — and
it would work correctly on any server where someone had set a cap, so it could
pass a staging soak and fail at the first customer. The live test pins this,
conditioned on `max_slot_wal_keep_size` so it reports the truth on a configured
server rather than failing on one.

What is used instead is `pg_current_wal_lsn() - restart_lsn`, plus the server's
own `wal_status`.

**Both were documented here as "always populated", and neither is.** A physical
slot created without reserving WAL returns NULL for `wal_status`, `restart_lsn`
and the subtraction all at once — measured on PostgreSQL 15. It means the slot
reserves nothing, so zero is the right answer; but "the server declined to state a
status" and "the server says fine" must not share a code path, so NULL is now its
own branch. A NULL status alongside a non-zero byte count is a **contradiction**
and is graded `at_risk`, never healthy: that is how a column the code failed to
read would otherwise become an all-clear.

They are still the right columns. `safe_wal_size` is NULL on every stock server;
these two are NULL only for a slot that genuinely reserves nothing.

**`restart_lsn`, not `confirmed_flush_lsn`.** The server retains from the first,
and the difference is not academic. Advance a slot's confirmed position past its
restart position and the two readings diverge completely — measured: 42,841,520
bytes from `restart_lsn`, **0** from `confirmed_flush_lsn`. A monitor reading the
wrong column reports a perfectly healthy zero while the database holds 41 MB it
cannot reclaim. This survived the first round of mutation testing, in code whose
own comment named the hazard; the live test now manufactures the divergence and
kills it.

**Manufacturing it needs `restart_lsn` held, and an idle slot does not hold it.**
Advancing a logical slot decodes up to the target, and at any `running_xacts`
record with no transaction in progress the slot may move `restart_lsn` up to it.
The server writes one at every checkpoint and every 15 s from the background
writer, so one landing between the load and the advance released the log for
real: the test read 56 bytes held and failed about one run in 125 (4 of 500
locally; #17), and a `CHECKPOINT` placed there fails it every run. The test now
keeps a transaction that has written open across the load and the advance —
decoding must restart before its first record, so the server cannot release past
it — checks that precondition against the server before asserting, and forces
the checkpoint on a disposable server so the adversarial ordering is exercised
every run (0 of 500 failed).

**Absence is not health.** A slot that has vanished reads as zero bytes retained,
which is exactly what a healthy idle slot reads. It gets its own level, because
otherwise the safest-looking number in the system is also the most dangerous one:
a missing slot is a stream that cannot resume, and every transaction since it
disappeared is unobserved.

**Worst-wins, and the server outranks us.** `wal_status` of `lost` means the log
is already gone; `unreserved` means removal is imminent. Both outrank the
configured byte budget, because the server is talking about data and the budget
is talking about disk.

**The vacuity came back anyway, through the budget parameter.** `Assess` takes a
byte budget, and a budget of zero was documented as deferring to the server — "a
real configuration, an operator who *has set* `max_slot_wal_keep_size`". The code
never checked that precondition. On a stock server the setting is `-1`, so
PostgreSQL never raises `unreserved` or `lost` at any volume, and review measured a
real slot holding **1.5 GB grading healthy**, permanently.

That is precisely the `safe_wal_size` failure this section opens by rejecting,
re-entered one parameter over, in the package written to avoid it. The observation
now carries whether the server has a ceiling at all, and the combination of no
budget and no server ceiling is its own level — `unguarded` — because **a check
that cannot fail is not a check**.

**What the valve DOES when it fires is deliberately not decided here.** The
options cost the customer differently — report degraded and keep streaming, stop
and alert (which does not help; an idle slot still pins WAL), or drop the slot
(which saves the primary and blinds detection until it is re-established). That
is a product decision, and deferring it costs nothing: the observation is what
makes the decision informed, and it is useful on its own.

**One action is prohibited in writing.** Never advance the slot to relieve
pressure. It works, it is a single call, it makes every graph healthy, and it
silently destroys exactly the evidence this product exists to preserve. It is
acknowledging on receipt, chosen deliberately. The only place that call appears
is in a test, to manufacture the `restart_lsn`/`confirmed_flush_lsn` divergence
above, with a comment saying so.

One property worth recording rather than rediscovering: an envelope's `Begin`
position equals its `Commit` position on this protocol. pgoutput's Begin message
carries the transaction's *final* LSN, which is its commit LSN, and the protocol
has no separate begin position.

**What a review found in the assembly stage, and the shape of it.** Eighteen
mutations survived the suite while all eight of the reviewer's controls died —
not because the tests were weak, but because of a structural gap. The golden test
pinned the decoded *messages*; the envelope tests covered the *change contents*;
and between "the message decoded correctly" and "the envelope is valid" sat every
field `Stream` writes, asserted by nothing. Survivors included the commit
position taken from the end LSN rather than the commit LSN — changing every
transaction's logical id — and the commit time shifted by an hour.

Four defects came with it, and each is the same family: a record that reads as
evidence and is not.

- **A tuple narrower than the cached relation was accepted silently.** Only the
  wider direction warned, though both mean the same thing: we are decoding
  against a stale copy. A table cached as `(id, email, name)` whose live form is
  `(email, name)` produced `key {id: "alice@example.com"}` with zero warnings,
  passing the contract, with values attributed to columns that did not send them.
- **The positional fallback `column_N` could collide with a real column.**
  `column_2` is a legal identifier; a relation carrying one had its transmitted
  value destroyed and replaced by another column's.
- **A key column arriving as SQL NULL was accepted as a key.** `WHERE id IS NULL`
  identifies nothing, but `len(Key)` was 1, so the contract's rule that a
  deletion must name its row passed. For identification, "is NULL" and "not
  captured" are the same fact.
- **A multi-relation TRUNCATE applied partially before erroring.** Four tables
  emptied, two recorded, `Seq` contiguous, passing the contract — the silently
  short record this stage exists to prevent, and the defeat of the reason a
  truncate expands one-to-many at all.

**Durable acknowledgement**, in `internal/pipeline`. It joins a source to the
ledger and exists for one rule:

> A source may never acknowledge a position whose evidence is not durably
> accepted.

Get it backwards and the failure is silent and permanent — PostgreSQL frees the
WAL behind an acknowledged position, so evidence not already stored is gone, with
no later run that can recover it and nothing downstream able to tell a dropped
transaction from one that never happened.

**The acknowledged position comes from the ledger, not from the envelope in
hand.** Acknowledging the envelope assumes the accept covered exactly it and that
nothing earlier is outstanding; asking the ledger removes the assumption. Its
contract already returns a flag that is false when nothing is accepted,
specifically so "an empty ledger cannot be misread as acknowledged up to position
zero" — the defect that comment records the prototype shipping, where the
replication position advanced on receipt and a crash produced a silent gap that
anyone able to crash the engine could arrange.

**Capped at what this process has received.** A durable ledger legitimately
holds more than the running process has seen — that is what surviving the
process means — so on a restart the ledger's highest accepted position can be
ahead of the transaction in hand. A source is right to refuse a position it
never emitted, because releasing WAL for transactions nobody has seen is the one
irreversible mistake available here. Both guards are correct, and together they
deadlocked: the first redelivered transaction after a restart was refused, the
run stopped, nothing was confirmed, and every later run met the same state with
`pg_wal` growing behind it (#153).

The acknowledged position is therefore the **lesser** of the two. When the
ledger is *behind* the envelope, something earlier is outstanding and the
ledger's answer wins — which is the whole reason it is asked, unchanged. The cap
bites only when the ledger is *ahead*, where the envelope's own position is
durable and seen, and replaying forward walks the acknowledgement up to the
ledger's so the slot catches up rather than stalling.

**And the position sent to the server is not the position that identifies the
transaction.** pgoutput's `Commit` carries both: a commit position, which is the
transaction's identity and what the ledger stores, and an end position one record
further on, which is where the stream may restart. Confirming the commit position
leaves the server decoding from the commit record itself, so every reconnect
redelivers the last confirmed transaction. The translation happens in the
engine-specific source at the moment of confirming, and nowhere else — the
envelope carries only the identity, because the resume position is a detail of
one engine's transport that no downstream stage can act on.

Releasing the span between them is safe, and the reason is worth stating rather
than trusting: what lies between a transaction's commit position and its end
position is that transaction's own commit record, and no other transaction's
commit can lie inside a single record. A transaction still in progress is not at
risk either — the server tracks that itself through the slot's `restart_lsn`,
which is why `restart_lsn` sits behind `confirmed_flush_lsn` rather than with it.

If the end position is missing or is not ahead of the commit position, the commit
position is confirmed as itself. That fallback is always the **lower** of the two,
so its cost is one redelivery and never a gap (#105).

An acknowledgement failure stops the run rather than being retried quietly: a
source that believes it has checkpointed further than it has resumes from the
wrong place, and the gap between the two is evidence nobody will look for. A
redelivered transaction *is* acknowledged, because it is durably held — the
ledger reports redelivery as "not new" rather than as an error, which is what
makes that distinction available at all.

**What the protocol still cannot give**, unchanged by the move: `TRUNCATE`
carries relation OIDs and **no row count**, so the size of a truncation remains a
catalog question; and a `DELETE` under the default replica identity carries only
the key, with every other column sent as NULL.

### 6.1 TransactionEnvelope — the contract

Versioned, engine-neutral, and the one artifact to get right before anything
else. **Implemented in `internal/evidence`.**

Nothing in the envelope may be PostgreSQL-specific. Engine differences are
confined to how a `Position` and a `Lineage` are produced, never to their shape —
which is what makes MySQL and MariaDB a connector project rather than a second
product.

```text
Envelope
  schema_version
  source_id, source_type          "postgresql" | "mysql"
  lineage                         the linear history a position belongs to
                                    PostgreSQL: timeline id
                                    MySQL:      server uuid
  transaction_ref                 the engine's own id. EVIDENCE, NOT IDENTITY
  begin, commit                   Position { raw, ordinal }
  commit_time                     the database's commit time, never receipt time
  changes[]                       ordered, sequence contiguous from 0
    seq, operation, schema, table, relation_oid
    key                           replica identity or primary key
    old / new                     per operation and replica identity
    warnings[]
  counts_only?                    set, with changes empty, when the transaction
                                  was too large to hold (the agent only)
    reason, changes, value_bytes, held_bytes, budget_bytes, memory_limit_bytes
    relations[] { schema, table, relation_oid, inserted, updated, deleted,
                  truncated, value_bytes }
  warnings[]                      unchanged TOAST, unsupported type, truncated
  actor { username, client_addr, application }   all nullable, never defaulted
```

**`counts_only` is a transaction recorded as counts.** The agent holds a
transaction whole until COMMIT, and past a memory budget it keeps only how
many rows each relation had inserted, updated and deleted, and how many
truncates. It is validated like changes are: every count names its relation,
none is negative, and they add up to `changes`. Only the agent writes one;
`quell-stream` sets no budget, and `quell-publish` refuses one, because the
bus carries a row per event and a counted transaction has none to send.
[`agent.md`](agent.md) says why it exists and what it costs.

**Position is engine-neutral by construction.** `raw` is the engine's own
rendering, kept for operators and for handing back to the engine — a PostgreSQL
LSN reads `0/3A2F110`, a MySQL binlog coordinate reads `mysql-bin.000042:1234`.
`ordinal` is a monotonic value the engine derives from it, and is the only part
downstream code may compare. A bare `commit_lsn uint64` would have forced MySQL
to lie about its own coordinates.

#### Identity, and the trap in it

```text
logical_id = <source_id>:<lineage>:<commit.ordinal>
change_id  = <logical_id>#<seq>
```

The obvious key is source plus transaction id, and it is **wrong** in a way that
stays hidden for a long time. PostgreSQL transaction ids are 32-bit and wrap
around, so on a long-lived source the same value recurs. A ledger keyed on it
eventually treats an unrelated future transaction as a duplicate of an old one
and silently drops its evidence — loss that looks exactly like correct
deduplication.

Commit position is monotonic and never reused within a lineage, so identity is
`(source, lineage, commit ordinal)`. Lineage is required precisely because a
failover can revisit positions the previous history already issued.
`transaction_ref` is still carried, because attribution joins on it, but
deduplication must not.

#### Three states, kept distinct

The value maps distinguish three things that are easy to conflate:

| Representation | Meaning |
|---|---|
| key absent from the map | the value was **not captured** — explained by a warning |
| value is `null` | the column is **SQL NULL** |
| value present | the column holds that text rendering |

Conflating "not captured" with NULL is how a detector ends up reasoning about
data it never saw.

#### Rules that must never be violated

1. **Commit time governs ordering and windows. Never `time.Now()`.**
2. **Unknown actor stays null.** Never backfilled with the replication account,
   and never the empty string — an empty string is how a missing value quietly
   becomes indistinguishable from an observed blank one. Enforced in validation.
3. **`logical_id` is stable across serialization, restart and replay.** Duplicate
   physical delivery is expected; duplicate logical evidence is a defect.

Identity fields are carried from day one even though attribution is best-effort.
Adding an identity column to an evidence schema later is a migration across every
stored record and every downstream consumer.

#### Rules the wire format enforces

Three of these exist because an adversarial review found the path by which each
one silently lost or corrupted evidence.

**A commit ordinal may not be zero.** `Since` uses an exclusive lower bound and
the zero position means "from the beginning", so a transaction at ordinal zero
would be accepted, acknowledged, and yet unreachable — the ledger would report a
position whose evidence cannot be read back. PostgreSQL never issues LSN 0/0;
the rule exists for engines that derive their own ordinals.

**Validation messages are rendered in a stable order.** Several checks iterate
maps, and Go randomises map iteration, so the same invalid envelope produced a
different message on each run. That message is embedded in the replay artifact,
which made the artifact non-deterministic **exactly when something had gone
wrong** — the case where a reproducible record matters most.

**Identity components may not contain the separator, and must be valid UTF-8.** A logical id is
`source:lineage:ordinal`. With a colon permitted inside either field the join is
ambiguous, and source `pg.example.com:5432` with lineage `1` produces the same id
as source `pg.example.com` with lineage `5432:1` — so the ledger drops one
transaction as a duplicate of the other. `host:port` is the obvious thing to type
into a source id, which makes this a configuration away rather than contrived.
Validation rejects it, loudly, at the point it can still be fixed.

**Nothing may follow the object on a line.** Decoding the first object and
discarding the rest means two canonical envelopes that lost the newline between
them read back as one, with no error and one transaction gone.

**Text must be valid UTF-8.** `encoding/json` substitutes U+FFFD for invalid
bytes and returns no error, so a latin1 or `SQL_ASCII` database, or any raw byte
column, would be recorded under a table name or with a value the database never
held. Validation refuses it, and capture must choose an explicit rendering and
attach `non_utf8_value`. Silent corruption is worse than a refusal.

**Per-operation shape is required, and tested with `len` rather than `nil`.** A
DELETE must name its row, an UPDATE must carry a key and the resulting row, an
INSERT must carry the row. Emptiness is length-based because the wire format
drops empty maps: testing `nil` would make a change valid before serialization
and invalid after, and for a system whose fitness function is byte-identical
replay, a validity verdict that flips across the wire means capture and replay
are checking different predicates.

#### Wire format

NDJSON, one envelope per line, and **byte-stable by construction**: HTML escaping
off, sorted map keys, and a fixed-width microsecond timestamp layout.
`time.RFC3339Nano` cannot be used because it trims trailing zeros, so the same
instant would serialize two different ways. Byte-stable replay is the fitness
function for the whole pipeline (§8.1), and it starts here.

**One transaction per line, and the line limit bounds THE READER.** An envelope
is a whole committed transaction held as a single value, and decoded it costs
several times its wire size. `DefaultMaxLineBytes` is 64 MiB, which holds roughly
730,000 row-changes — measured at about 92 bytes per single-column-key deletion,
so a 100,000 row deletion is 8.7 MiB. It is configurable, and exceeding it is an
error naming the line and the limit, never a truncation.

**It is not a bound on the live path, and this paragraph used to say it was.**
`DefaultMaxLineBytes` lives in `evidence/codec.go` and bounds `ReadNDJSON`, which
`replication`, `pipeline` and `pgoutput` reach **zero times**. Nothing caps an
in-progress transaction decoded from a replication stream. Measured, with
distinct values per row (`go test ./internal/pgoutput -bench TransactionMemory`):

| row width | bytes per change | one 730,000-change transaction |
|---|---|---|
| id only | 721 | **502 MiB** |
| ~120 bytes | 833 | **580 MiB** |
| ~600 bytes | 1,345 | **936 MiB** |

MiB, not MB: 721 × 730,000 is 526 MB and 502 MiB, and the column said MB while
holding the second. The last row also said 937 and 1,345 × 730,000 is 936.37 —
corrected after a review recomputed it, having been checked once and waved
through on a value that had already been computed as 936.4. A factor of 1.05 changes nothing about the conclusion and
this project has just spent a fix on a formatter that was one off at a unit
boundary, so the label matches the number.

The per-change figures reproduce (`go test ./internal/pgoutput -bench
TransactionMemory`) and the property they rest on — that each row holds its own
value rather than pointing at a shared one — is now a test rather than a
comment. Seeded with the original bug, all three widths report 704.9
bytes/change to the decimal, which is what the comment had recorded and nothing
had checked.

So the figure the doc quoted was an order of magnitude low, for a code path it
does not cover.

**And the obvious fix is a trap worth naming.** A per-transaction change cap
bounds the memory and blinds the product to its primary case: the largest
transaction in the stream is the one a mass deletion produces, so a cap that
refuses or truncates it loses exactly the evidence Quell exists to keep. Any
bound here has to degrade toward *summarising* a huge transaction — keeping
counts and per-relation totals while dropping per-row detail — rather than
toward dropping it. That is a different piece of work from a limit check, and
issue #107 carries it.

Removing the bound would be worse than a low one: an unbounded reader turns a
corrupt file with no newline into an out-of-memory crash rather than an error.
For transactions genuinely beyond any sane cap, the answer is **streaming decode
of in-progress transactions** (PostgreSQL 14+), which belongs with a live source
at M3 — not a larger buffer.

Golden fixtures live in `testdata/envelopes/` and are generated rather than
hand-typed, so their bytes are canonical by construction: `make fixtures`.

### 6.2 Ledger

Append-oriented, unique on `logical_id`, atomic per transaction — a transaction
and all its changes land together or not at all. **Implemented in
`internal/ledger`.**

```go
Accept(ctx, envelope) (isNew bool, err error)
Get(ctx, logicalID) (envelope, found bool, err error)
Since(ctx, sourceID, lineage, after Position, limit) ([]envelope, error)
Accepted(ctx, sourceID, lineage) (Position, found bool, err error)
```

**A conflict is not a duplicate.** Two transactions sharing an identity but
carrying different evidence are refused, by comparing canonical bytes on the
duplicate path. Redelivery reports itself through the returned flag; treating a
conflict the same way is how a genuine identity collision hides, because the
second transaction disappears and the ledger reports a healthy duplicate.

One exception, and it is narrow: when either record is `counts_only`, the two
are the same transaction at two resolutions if its identity, ref, positions
and commit time agree, and the ledger keeps the record it has. A counted
transaction is redelivered whole after the task is given more memory, and
refused as conflicting, the agent the customer resized would stop at it. The
stored header is read from a bounded prefix, never the whole record.

`Accepted` is the load-bearing method. **A source may acknowledge up to that
position and never past it.** The prototype advanced its replication position on
receipt instead, so a crash produced a silent gap — and an attacker able to crash
the engine got a free blind window. Making the ledger the sole authority turns
the invariant into something the types help enforce rather than something a
future author has to remember.

The second return value is not decoration: an empty ledger must report *nothing*
rather than position zero, because a caller reading zero as "acknowledged up to
zero" would advance a source past evidence that was never stored.

#### Storage: in memory first

M1 and M2 need no database, and the ledger's essential properties —
idempotency, atomicity, commit-order retrieval, and the accepted position — are
all fully testable in memory. Persistence is a different property and does not
become load-bearing until M3, when a live source has to survive a restart. Taking
on a SQLite dependency before then would also cut against single-binary
distribution: the cgo driver breaks static cross-compilation, and the pure-Go one
is a large transpiled dependency.

What makes this sequencing rather than a shortcut is the **conformance suite** in
`internal/ledger/ledgertest`. It is written once and every implementation runs
it, so a persistent ledger added later is judged against exactly the properties
the first one established and the two cannot quietly diverge. If that suite is
thin, this decision was wrong.

The in-memory implementation stores evidence in its canonical serialized form
rather than as a struct. That costs a little CPU and buys two properties
outright: a caller cannot mutate stored evidence by holding on to the maps it
passed in, and anything retrieved re-marshals to exactly the bytes accepted.
Evidence that can change after the fact is not evidence.

#### A limit worth stating

`Accepted` reports the *highest* accepted position. That is safe to acknowledge
only because a `Source` delivers in commit order, which makes the highest
accepted position also the watermark below which nothing is missing. **A ledger
cannot detect a gap on its own** — it does not know what it was never sent. Gap
detection belongs with a live source at M3, where the engine's own positions can
be compared against what was accepted.

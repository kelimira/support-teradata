# The agent

Why `quell-agent` speaks the protocol it speaks, and the one rule that makes
it a different program from `quell-stream` plus `quell`. The contract itself is
[`../../api/agent/openapi.yaml`](../../api/agent/openapi.yaml); this document
does not repeat it.

## The protocol is the windower's store surface

The windower (`internal/windower`) needs six things from whatever it persists
to: where the last window ended, the rules to judge by, a place to put a size
sample, a place to put a window, the findings still open for review, and a way
to mark one explained. The protocol is exactly those six calls plus the three
an unattended process needs around them: register, heartbeat, and the slot's
own health (coverage gaps, retention). Nothing on the wire exists because a
server wanted it; every path exists because the agent has to make that call to
do its job. That is what keeps the server side small enough that any product
answering these paths is a server the agent can report to.

Every mutation is idempotent on its content. A window is keyed by agent,
lineage and end position; a detection by the finding id, which is a content
hash; a snapshot by agent and moment. A request retried after a lost response
changes nothing, which is what lets the client retry 5xx and network failures
without a transaction.

The wire types live in `internal/protocol`, and the JSON field names there
are the law. `windower` produces `protocol.JudgedWindow` directly, so there is
no translation layer to drift.

## The acknowledgement rule

`quell-stream`'s rule is that a position is acknowledged only after its ledger
holds the evidence durably. The agent keeps that rule and adds a stricter one
on top:

> The slot is acknowledged only up to positions the server has accepted a
> window for.

The reason is where the record lives. `quell-stream`'s ledger IS the evidence,
on the operator's machine. The agent's ledger is a working file on a customer
host that may be reimaged tomorrow; the record is the server's, and
write-ahead log is released only for evidence the record holds a verdict on.
If the host dies with evidence the server has not seen, the slot still holds
that log and the next agent reads it again.

Mechanically: the pipeline asks to acknowledge what the ledger holds, and
`agent.ackClamp` sends the lower of that and the floor. The floor starts at
`GET /windows/last` and rises each time `POST /windows` returns
`accepted: true`; the clamp then acknowledges again at once, so the slot
moves when the server accepts and not at the next transaction.

**A quiet database.** Under that rule alone an idle server would retain log
for ever on the agent's account: nothing arrives, no window closes, nothing is
acknowledged. The measured cost is in `replication.Conn.SetSettled`: 64 MB
every five minutes on an idle RDS instance. So a keepalive's position is
confirmed when the source holds nothing in flight AND the ledger holds nothing
past the floor. The second half is the agent's; without it a keepalive would
release log for evidence only this host holds.

**A refused token.** 401 and 403 are terminal for reporting and never for the
stream. The stream keeps reading into the ledger, the windower fails each tick
and says so once a minute, nothing is acknowledged past the floor, and the
backlog is judged when the token works again. The cost of a bad token is
retained write-ahead log, bounded by how long the token stays bad, and never
a hole in the record.

## What the ledger holds, and for how long

Row contents never reach the ledger. `internal/minimize` keeps key columns and
hashes every non-integer key value under a key derived from a secret and the
source id; the corpus is judged with and without it and every finding must be
identical. The secret is `ELASTIO_DBMON_HASH_SECRET` (`QUELL_HASH_SECRET` before 0.1.5), or one generated on first start
and kept beside the ledger, because it must be stable for the life of the
ledger: a restart resumes from the slot's position, behind the ledger, and
redelivered transactions minimised under a fresh key would be refused as
conflicting evidence on the first one.

The ledger is also what review reads: whether a standing finding is explained
by later activity is decided by re-reading the finding's original window, and
what followed it, from the ledger. That read is bounded like a window: when
the finding's evidence and what followed are more than `Policy.MaxBytes`, the
finding is left standing, logged once, and never explained automatically,
because decoding it whole was measured to take the agent past its memory. So a ledger lost with its host costs more than a
restart: findings standing at the time can never be explained, because the
window they would be compared against is gone. On UAT a finding at 14:56, a
Fargate task replacement at 15:13 and a row-for-row refill at 15:16 left the
finding standing. The Fargate module (now in `elastio/elastio-stack`, `database-monitoring/terraform`) therefore
keeps the ledger on EFS by default and the key in Secrets Manager as
`ELASTIO_DBMON_HASH_SECRET`, so both survive a task replacement. Wherever the agent
runs, the ledger directory should be durable storage, one writer at a time:
there is no lease, and two agents on one ledger would corrupt it.

Judged evidence is pruned once no standing finding under review can still
need it, so the ledger is bounded by the review period. `ledger.File.Prune`
compacts the file in the same call, because the file is the index's only
source on open and a prune that came undone on restart would not be a prune.

## What is interpreted, not specified

Three things the contract leaves to the agent, and what this one does:

- `system_identifier` is read with `IDENTIFY_SYSTEM` on the replication
  connection rather than `pg_control_system()`. It is the same number, and
  `IDENTIFY_SYSTEM` needs only the REPLICATION privilege the agent already has.
- `lineage` is `<system_identifier>-<timeline>`, joined with a hyphen because
  evidence identity joins its parts with colons and refuses one inside a
  part. The evidence `source_id` is the system identifier alone.
- A 404 from `.../explained` is treated as done: a detection the server no
  longer has cannot be left standing, and failing the tick for it would fail
  every tick after.

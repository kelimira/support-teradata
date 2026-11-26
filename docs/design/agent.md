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

### What an incident view is given (0.1.13)

Four optional fields let a server group findings into incidents and show a
recovery point without the evidence. All are additive, so the protocol
version does not change and a server that does not know them ignores them.

- **`observed.last_commit_before`** and
  **`observed.transactions_after_last_commit_before`**, on every finding with
  an observed span. The commit immediately before `first_destructive`, in
  commit order: a fact read off the stream, not an onset estimate. When the
  destruction opened its window there is no predecessor inside it, so the
  windower supplies the window's start (the previous window's last commit)
  and completes it from the ledger with its transaction id and commit time;
  if the ledger no longer holds that transaction it sends the position alone.
  It is absent when nothing committed before the window on its lineage. The
  count is this window's transactions after that commit, the destructive ones
  included. Neither is part of the finding id.
- **`commits`** and **`commits_truncated`**, on a window that raised anything
  (some finding whose verdict is not `no_destruction`). Every transaction the
  window judged, in commit order, with per-relation insert/update/delete/
  truncate counts and whether it is in a finding's evidence. Counted exactly
  as `relations` is, so a transaction held only as counts is listed like any
  other; no key or value is read into it. At most 200, keeping the commits
  nearest the destructive ones.
- **`encrypted_columns[].first_commit`** and **`.last_commit`**: the earliest
  and latest transaction whose sampled values went into the verdict on that
  column. On a sampled column they bound the sample, not every write.
- **`stream.lag_seconds`** on the heartbeat: from the primary's clock on the
  latest keepalive or data frame (when it sent it) to when the agent took it
  off the stream. It includes any clock skew; a negative difference reads as
  zero. That clock is used for nothing else and never reaches evidence.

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

**A restart with a window open.** The second half has a trap. The ledger
outlives the task (EFS), so a successor can open with evidence past the floor
that no accepted window covers. The windower picks it up as the open window,
which closes on quiet time, and quiet time came from the last transaction
*on this connection*. On a quiet database there is none. So the window never
closed and was never accepted, the floor never rose, `settled` never held, and
the slot never advanced. On orders-uat on 2026-10-01 a task replacement at
17:36 left a window open. The slot then held 128 MB more every ten minutes
until RDS invalidated it at `max_slot_wal_keep_size` (2 GB), 2h41m later. The
evidence before 31/401465A8 was kept; what committed between that and the
recreated slot was not observed. Now, when nothing has arrived on the
connection, quiet time counts from `CaughtUp`: the moment the stream is known
to have read everything written before it opened (`docs/design/evidence.md`).
That is less than the true quiet time, because the open window's last commit
predates the connection. So a window can close late but never early, and
never while a transaction that belongs in it may still be in the backlog.

*Correction, 2026-10-02 (#21).* The account of orders-uat above is wrong in
its cause. The server's records show no window was open at either replacement:
the last heartbeat before each (0.1.8 at 17:35 on 10-01, 31c904c at 17:52 on
10-02) reports the ledger's position equal to its acknowledged one, and the
last accepted window ends exactly there (31/401465A8 on 10-01). The 64 MB seen
after the 10-02 upgrade is the five-minute archive switch RDS makes on an idle
instance, which a healthy slot shows all day; a transaction committed at
17:56:23, two minutes after the start, and the slot was released a minute
later as usual. What held the 10-01 slot is not established. Against a real
walsender -- PostgreSQL 15, PostgreSQL 16, and the same RDS instance with the
production intervals -- both 0.1.9 and the current agent release a restarted
idle slot, with a window carried and without: a carried window's last
transaction is redelivered, because the stream resumes at its commit position,
so quiet time counts from that delivery and `CaughtUp` is not what closes it.
`TestLiveARestartedAgentClosesTheWindowItCarriedWithoutAWrite` and
`TestLiveARestartedAgentAdvancesAnIdleSlotWithoutAWrite`
(`internal/agent/live_restart_test.go`) hold that, with nothing written after
the restart: the slot's `restart_lsn`, the end of what the issue measured as
held (`pg_current_wal_lsn() - restart_lsn`), must pass everything written
before it. They run in CI.

*Follow-up, 2026-10-03 (#21).* The server's records narrow 10-01 to a stream
that was silent from its first second: one walsender lived from 17:38:04 to
the invalidation at 20:19:08, kept receiving the agent's status updates, and
never had a keepalive confirmed, while every heartbeat said `streaming`
because nothing had ever been heard. Why the walsender sent nothing is still
not established. What is fixed is that the agent could not notice; see the
next paragraph.

**A stream the server falls silent on.** Since every status update asks for a
reply (31c904c), a healthy walsender answers at least every fifteen seconds
(one and a half status intervals; `replication.Conn.keepStatus`), data or no
data. So silence on a connected stream is never a quiet database, and the
agent acts on it, measured from the last thing heard or, when nothing has been,
from when the stream opened:

| Silence | Heartbeat | Stream |
|---|---|---|
| up to `Intervals.Keepalive` (1 min) | `streaming` | kept |
| past `Keepalive` | `degraded`: "nothing heard from the server since the stream opened 1m5s ago; reconnecting after 2m0s" (or "for 1m5s" once something was heard) | kept |
| past `2 × Keepalive` | `unreachable` with the reason, for the backoff | closed; the supervisor reconnects with its usual backoff |

A minute is four of those fifteen-second reply intervals, and PostgreSQL's own
default `wal_sender_timeout`. The reconnect waits a second minute so that the
server's heartbeats (every 30 s) carry the degraded state before the agent acts
on it: a reconnect that works at once would otherwise leave no trace outside
the agent's log. Both derive from `Keepalive`, the measure `quiet()` already
uses for "connected in name only", so there is one number to change. The
decision reads the wall clock, which is right: it is liveness of a connection,
not membership of a window, so invariant 1 does not apply.

The reconnect changes nothing about acknowledgement (`agent.silenceWatch`). It
ends the stream the way any failed stream ends: what the ledger accepted stays
accepted, nothing is confirmed that was not, and the new connection resumes
from the ledger's position, so what the server sends again is a duplicate
delivery the ledger already deduplicates by logical id. On 10-01 this would
have shown `degraded` within a minute and started a new walsender within two.
`TestLiveASilentStreamIsDegradedAndReconnected`
(`internal/agent/live_silent_test.go`) holds it against a real walsender: a
proxy forwards the stream's start and then drops everything the server sends,
while the agent's status updates still reach it; the heartbeat must say
degraded, the slot must hold while silent, and after the reconnect the idle
slot must confirm past log written during the silence. On the previous code the
heartbeat says `streaming` for as long as the test waits.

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

## The learning period

The agent learns which relations of this database routinely lose most of their
rows in one window, and then judges with what it learned
([`rules.md`](rules.md) §6.7.2). The learning period is
`ELASTIO_DBMON_LEARN_DAYS` days of commit time from the first window learned,
14 by default, at most 3,650. `0` turns learning off.

- **During learning, findings are exactly what they would be without it.** A new
  database is never less watched than before.
- **The agent learns only from a window the server accepted,** and skips a window
  at or before the last one learned. A window judged again after a restart is
  not counted twice.
- **A new profile learns nothing the ledger already held.** It starts after the
  ledger's last accepted position when the agent starts. On UAT the database
  had been idle for five days, and the ledger still held a transaction from
  before the upgrade. Learned, it started the period five days in the past, and
  the first new window froze the profile with nothing learned. A profile file
  from before this rule (version 1) is read as unreadable, so learning starts
  again.
- **Known limit: an idle gap longer than the period ends learning.** The period
  is commit time, so a database with no deletions for 14 days learns little.
  The profile then explains less, which is the safe direction.
- **The profile is kept beside the ledger** as `<ledger>.profile`: relation names
  and counts, no keys or values (invariant 11). It goes on the same durable
  storage as the ledger, so a task replacement does not start learning again. If
  the file is lost or unreadable, a new learning period starts. That is the safe
  direction.
- **When the period ends, the profile is frozen** and the agent logs it once.
  To learn again, remove the file.

**Specified, not built.** The server does not know the agent is learning, so the
UI cannot show "learning, day 5 of 14", and an operator cannot approve a monthly
job that 14 days cannot see. Both need the profile to be reported in the
heartbeat and a server setting in place of the environment variable. See
"Settings from the server".

## A transaction too large to hold

A transaction is held whole until COMMIT, because a window is judged on whole
transactions. One large enough takes the agent past its memory: 0.1.5 at the
Fargate floor (512 MiB) was killed at about 600,000 rows. The task is
restarted, the slot redelivers the same transaction, and the agent dies on it
again, while the slot retains write-ahead log on the customer's database for
as long as that goes on. That crash loop is the worst way this product can
fail, so the agent never holds a transaction past a budget.

**The budget.** `pgoutput.Stream` estimates, change by change, what the open
transaction costs to hold (`heldBytes`, 1.03 to 1.10 times the measured heap
for every change shape, and never below it: `TestTheEstimateIsNotLowerThanTheHeap`).
Past `sizing.TransactionPercent`, 30% of the Go memory limit, it lets go of
every change it holds and counts the rest. Not 50%: judging the window the
transaction lands in decodes it again and builds the feature maps over it, a
peak of 1.3 to 1.6 times the held size in `bench/burst`, and the stream may be
assembling the next transaction to the same budget meanwhile. That worst case
is about 2.6 budgets, 78% of the Go limit at 30% and 130% at 50%. At 512 MiB
the budget is 123 MiB: about 275,000 rows deleted, or 170,000 inserted, under
a single integer key.

The Go memory limit is `GOMEMLIMIT` when set, else 80% of the memory limit the
agent finds (`internal/limits`): its cgroup's, the nearest cgroup above it,
or the ECS task metadata's `Limits.Memory`. The third exists because a Fargate
task's limit is on the task and the container's own cgroup reads `max`: 0.1.5
found no limit on UAT and set no `GOMEMLIMIT` at all. With no limit found, the
budget is the smallest task's, so an agent that cannot see its limit counts
early rather than dies. The first log line names where each limit came from.
`GOMAXPROCS` follows the metadata's `Limits.CPU` (whole CPUs, rounded up)
only where the Go runtime could not see a quota itself.

**What is persisted.** A counted transaction is written to the ledger as
`evidence.CountsOnly`: per relation, rows inserted, updated and deleted,
truncates, and the bytes of column values the stream carried; the total, the
estimate of what holding it would have cost, the budget, and the memory limit.
No changes, no keys. A million-row DELETE is a 705-byte record, so the next
start reads nothing large back and no window decodes anything large.

**How it is judged.** From the counts, in a window like any other. The
proportion of a table removed needs only counts and a table size, so bulk
deletion fires as it would held (invariant 8), and declared limits apply.
Everything that needs a row's identity withholds its claim, in the direction
that cannot hide destruction, and says so (invariant 7): the refill check and
review (`explained-by-later-activity`) are not applied, with the reason
"transaction too large to hold in memory", and a counted relation is never
refilled, so counts never buy suppression; churn is zero, key shape unknown,
and counted updates are unidentified, so rows rewritten is a floor and the
overwrite finding carries a not-applied `row-identity` check. The copy
detector needs only counts and is unaffected.

The window also carries one observation, detector
`quell.oversized_transaction`, verdict `undecidable`, severity `none`, whose
`oversized` object is the shape the server reads (shared-services#357):
`rows_by_relation` (rows inserted, updated or deleted, per relation),
`bytes_seen`, `memory_limit_bytes`, `budget_bytes`, and
`recommended_task_memory_mib`, the smallest preset (512, 1024, 2048 or 4096)
whose budget holds the largest counted transaction with 25% headroom, or past
xlarge the smallest multiple of 1024 MiB that would, which can exceed what
Fargate allows and then says so (`sizing.Recommend`). A `transactions` list
beside them carries each counted transaction's commit position and time,
rows by relation, and held-size estimate, which `observed` also points at.
One observation per window, not one per transaction, because the server
keeps one detection per detector per window. All of it is in the finding's
identity.

**Progress.** Nothing about the acknowledgement rule changes. The counted
transaction is accepted into the ledger, the window is offered, and once the
server accepts it the slot advances past the transaction as for any other.
`TestAnOversizedTransactionIsJudgedFromCountsAndTheSlotMovesOn` drives 19,000
deletes through the real decoder under a 64 KiB budget and holds each step.

**Redelivery at another resolution.** Whether a transaction is counted
depends on the budget, and the budget on the task's memory, so the task the
customer resizes to can decode whole a transaction the smaller one counted,
when the slot redelivers it. The ledger treats the two records as one
transaction at two resolutions: when either is counts-only it compares the
transaction's identity, ref, positions and commit time, read from a bounded
prefix of the stored record, and keeps the record it has. A genuine identity
collision still differs there and is still refused. The reverse direction, a
transaction held whole by a larger task and then a smaller one, keeps the
whole record, which the smaller task decodes when it judges the window.

**Measured** (`bench/run.sh burst`, 0.25 vCPU, 512 MiB, linux/arm64, one
DELETE of 1,000,000 rows then one INSERT of 500,000, 2026-09-24). 0.1.5 was
OOM-killed 42 s after the DELETE committed, at 468 MiB peak RSS, and judged
nothing. This agent: peak RSS 235 MiB, not OOM-killed, both windows judged,
75 s and 69 s after commit including the 60 s idle close, each from a
705-byte ledger record. The DELETE window is a HIGH bulk-deletion finding and
an observation recommending 4096 MiB (446 MiB estimated to hold, 123 MiB
budget); the INSERT window, an observation recommending 2048 MiB. In
`bench/burst`, the same DELETE under a 4096 MiB task is held whole.

**A size estimate older than the stream.** The bench run above found the
INSERT window reporting 500,000 rows gone that the stream had carried in the
DELETE window before it: the before sample's `reltuples` had not been
refreshed. A gap now credits the removals the stream carried after each
estimate was made, from a log of judged windows kept at
`<ledger>.removals`; [`enrichment.md`](enrichment.md) has the mechanism and
the two properties it is held to.

**The heartbeat** reports what the agent runs in, each field absent when
unknown: `memory_limit_bytes` (the limit found above), `memory_peak_bytes`
(the process's peak resident set, `VmHWM`: resident memory, which is what the
limit is enforced against, not Go heap) and `task_cpu_millis`.

## Content analysis: the one place row contents are held

Everything above keeps row contents out of the agent: changes are minimised as
they are decoded (`internal/minimize`), and the ledger holds keys and counts.
The overwrite detector cannot separate a migration from an attacker encrypting
rows in place without looking at the new values
([`integration.md`](integration.md) 12.8), so content analysis has to break
that rule somewhere. It breaks it in memory, briefly, and only when turned on.

- **Off unless ED is named.** `ELASTIO_DBMON_ED_ADDR` turns it on;
  unset, the agent is exactly what it was.
- **Sampled before minimising, never stored.** The live source hands each
  change to `content.Collector` and then to the minimiser, so the ledger still
  never sees a value. The collector keeps a bounded sample per column: 128 KiB
  per column and 4 MiB altogether by default, deterministically thinned so it
  still spans the whole window. It files values under the commit that follows
  them, and a redelivered transaction is kept once.
- **Written out only for ED to read.** When a window closes, its sample is
  written to `ELASTIO_DBMON_ED_SCRATCH_DIR` (default
  `/var/lib/elastio-dbmon-ed`), a task-local volume ED mounts at the same path.
  ED is asked, and the file is removed whether or not it answered. The command
  refuses a scratch directory inside the ledger's, because that is durable
  storage.
- **Only the verdict leaves.** It goes into the rule stage as
  `rules.Config.Encrypted` and reaches the server inside the overwrite finding:
  `encrypted_columns`, a `content-analysis` check, and the explanation. The log
  names columns and verdicts, never values.
- **It raises and never silences.** If ED cannot be reached or cannot see the
  directory, the agent says so and judges the window without a verdict: the
  finding it would have produced anyway. A verdict is cached for the window it
  was asked about, so a window the server refused is judged the same way when
  retried; its sample was spent the first time. Measured: without that cache,
  a refused window lost its verdict on retry.
- **What a restart loses.** The sample is in memory, so a window open across a
  restart is judged on the values seen after it. It is not raised by what was
  lost, and nothing is withheld because of it.

ED runs beside the agent. In the Fargate module that is a second container in
the task, built for arm64 and amd64 from the commit this repository pins
([`integration.md`](integration.md) 12.8), reached at `127.0.0.1:50051`.

## Settings from the server

An admin can tune a running agent from the database's drawer in Elastio, and
the agent takes the change at its next tick without a restart. The settings
travel on calls the agent already makes: the register reply and every
heartbeat reply carry `settings` (`AgentSettings` in the contract), and every
heartbeat reports back what is in force (`AppliedSettings`). Nothing connects
into the customer's network to deliver them.

| setting | deployed | bounds |
|---|---|---|
| `window_idle_seconds` | 60 | 10 to 3600 |
| `window_max_span_seconds` | 900 | 60 to 3600, never below the idle period |
| `review_minutes` | 60 | 30 to 1440 |
| `size_sample_seconds` | 60 | 30 to 3600 |
| `content_analysis` | as deployed | off only |

**The deployment is the ceiling.** A setting tunes how the agent judges what it
already reads. None can widen what it reads or where it sends it:
credentials, slot, publication, server URL and task size are not settings.
Content analysis, the one place the agent holds row contents, can be turned
off from Elastio but never on. Turning it on is the customer's decision, made
in their deployment (invariant 11).

**The agent is the authority.** `agent.ApplySettings` checks every value. A
value outside its bounds is refused, the deployed value stays in force, and the
refusal is reported with its reason. The server checks the same bounds so the
UI can say no before saving, but the agent never trusts that it did. Of an idle
period and a longest window that disagree, the one the server set is refused.
The 30-minute floor on review is the shortest period that keeps the corpus
baseline (`window.DefaultPolicy`).

**Where it applies.** The windower gets the policy in force between ticks, from
the one goroutine that owns it, so a window is never judged under a policy that
changed mid-tick. The observer resets its ticker. The decoder checks a flag on
each change before sampling a value. Turning content analysis off pauses the
collector: everything it holds is dropped at once, so no row value stays in
memory while it is off. That includes values sampled earlier in a window still
open. Turning it back on mid-window judges that window only on what arrives
afterwards, as a restart would. A window the server refused while it was on,
and which is retried after it is off, is retried without its verdict.

**What is not settable, and why.** The memory bounds on a window
(`MaxTransactions`, `MaxBytes`) and the transaction budget follow from the
task's memory, which only the deployment can change. The status interval on
the replication connection follows the database's own `wal_sender_timeout`
(#9), and a setting could only make it wrong.

An absent `settings`, or an absent field, means as deployed. A server older
than this protocol therefore leaves the agent exactly as it was deployed, and
an agent older than 0.1.9 sends no `AppliedSettings`. The server reads that
absence as an agent that cannot apply settings.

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

### Corruption in replicated writes

When content analysis is deployed and enabled, the agent also checks complete
values from replicated inserts and updates using ED's `AnalyzeFile` API with corruption detection enabled.
It keeps a separate sample, before minimisation: at most 16 values per column,
256 values and 1 MiB overall, including the open transaction. Values larger
than 64 KiB in transport form are skipped whole, never truncated. PostgreSQL's
column type identifies bytea, so a text value resembling hex is not decoded.
Checks run serially with a 10-second total window deadline; an ED failure cannot
remove an already confirmed corruption verdict or suppress existing detectors.
Scratch files are private and removed after analysis. Values never reach the
ledger or server. Confirmed damage produces `quell.corruption` with
`corrupted_columns` and counts of damaged column values. Those are not distinct
row counts, table-wide coverage, or evidence of when corruption began.
Unsupported formats and unsampled values do not establish a clean database.
The positive verdict is cached for upload retries, separately from encryption,
and never applied to another window during retrospective review.

### Selected databases on one PostgreSQL server

The parent deployment polls a server catalog using its existing connection settings. Discovery substitutes only advertised database names and checks CONNECT, schema USAGE, SELECT, logical WAL, replication privileges, database CREATE, and table ownership. Admin-selected children have their own agent identities, ledgers, publications and slots. Scan-only children need no replication resources. The deployment serializes on-demand SQL jobs before claiming their leases so queued jobs do not expire while waiting.

Managed resource names must match the selected child UUID. Deselecting a child stops and awaits its runtime before dropping its inactive managed slot and publication. Customer-created resources are not touched. Superuser publications include future tables automatically; owned-table publications refresh once a minute. Setup or publication refresh failures are logged. The existing primary database's setup is unchanged.

## A new server identity: upgrades and restores

The server records a database under its `system_identifier`, and the agent's
source id is that identifier. A major-version upgrade, a restore and a clone
each start a new cluster with a new identifier, so the same database comes
back as an unknown server. A registration under a known database name with
another identifier is refused with 409. When the calling key is that
database's own, the 409 says `SYSTEM_IDENTIFIER_CHANGED` and the agent
registers once more with `rebind: true`. The server moves the record
(`rebound_from` in the reply) only when the gateway identified the key as the
record's, the host and port are unchanged (or the operator set
`ELASTIO_DBMON_REBIND_ALLOW_HOST_CHANGE`), and the old server's agent has been
silent for three heartbeats. Every other answer, including `REBIND_REFUSED`
with its reason, stops the agent as a 409 always has.

After a rebind the agent re-creates the slot it was deployed with if no slot of
that name exists. It is the only time the agent creates a slot. The operator
dropped the slot because the upgrade required it, and the server has just
agreed that this is the same database. A slot that cannot be created is not
fatal: the observer reports it missing as a coverage gap. The new identifier
starts a new lineage, so the ledger and the server's windows from before the
upgrade are not resumed from. What committed between the old slot being
dropped and the new one being created was not observed. The runbook is
[`docs/MAJOR-UPGRADE.md`](../MAJOR-UPGRADE.md) (elastio/blue-stack#18080).

## Updates: where the replacement image comes from

The agent never replaces itself. A separate updater (`deploy/updater/`) takes
a request from `update/work`, resolves the channel's `latest` image to a
digest, verifies it with a locally configured signing key, and reports
`update/report` stages. The images are published twice by release CI with an
identical digest: to ECR Public, and to Elastio's private release ECR, which the
appliance registry serves.

The updater pulls through the registry first, with a short-lived pull-only
credential it asks the server for (`update/pull-credential`), and falls back to
ECR Public on any failure, naming the failed step in the job detail. The
boundary is the same as for the agent's reporting: **the customer side talks
only to the server; the server talks to the registry.** The only customer-side
contact with the registry is the image pull itself. Docker and VM deployments
run the verified digest from whichever registry served it, since the local
image cache keeps a restart independent of that registry. ECS task definitions
always name ECR Public at the verified digest, because Fargate pulls again on
every task start and a task definition must not depend on the registry, or on
a credential that expires in an hour.

On ECS the updater is its own image, `elastio-database-monitoring-updater`,
which the Terraform module runs as a second service beside the agent and
release CI publishes exactly like the agent (both ECR Public registries, the
private release ECR at the same digest, signed). Fargate has no Docker daemon,
so that mode is daemonless: `crane` resolves digests, `cosign` verifies them,
both reading a throwaway `DOCKER_CONFIG` whose auth entry is written directly
rather than by `docker login`, and boto3 registers the task definition. The
updater needs the agent id in its configuration: the server has no route that
returns it for a token alone, and the only one that returns it at all is the
agent's own registration, which the updater must not imitate. The full
behaviour is in [`deploy/updater/README.md`](../../deploy/updater/README.md).

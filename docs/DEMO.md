# Running the demo

> The one-page version for the room — pitch, narration cues, the five beats and the
> diagram — is `docs/Quell Demo Runbook.html`. This
> document is the operator's side: the commands and what to do when one fails.

Five minutes. Ordinary database work produces nothing; one transaction produces a
specific, evidenced finding on the dashboard.

## What it shows, and in what order

**Beat 2 comes before beat 3 deliberately.** Detecting a large deletion is about
forty lines of code. The question anyone in the room actually has is *how often
does this fire on my nightly purge*, so ordinary work is the opening argument and
the destruction is the answer to it.

| beat | what happens | what Quell says |
|---|---|---|
| 1 | a database with realistic volume | — |
| 2 | retention purge, ETL truncate-and-reload, migration backfill, all with live OLTP beside them | **no finding** — recorded as `INFO` for evidence, not raised as an alert |
| 3 | one transaction removing 95% of a table | **finding**, with the relation, the share, the transaction and the recovery point |
| 4 | one transaction **encrypting** 90% of a table in place, deleting nothing | **finding** from the *second* detector — the first correctly reports nothing destroyed |
| 5 | one transaction copying 16,000 rows into a staging table, destroying nothing | **finding** from the *third* detector, filed as exfiltration — Quell sees the copy land, not the read that filled it |
| 6 | one transaction encrypting a table **nobody set a limit on** | **nothing Quell can call** — then a content analyser reads the values, and the same window becomes a finding |

## What you need first

The demo watches a real PostgreSQL through real logical replication, so there has
to be one. This document assumed it, which made it unfollowable on a machine that
did not already have the container:

```bash
docker run -d --name postgres-source -p 5435:5432 \
  -e POSTGRES_USER=replicator -e POSTGRES_PASSWORD=password -e POSTGRES_DB=testdb \
  postgres:15-alpine \
  postgres -c wal_level=logical -c max_replication_slots=10 -c max_wal_senders=10 \
           -c wal_keep_size=512
```

`wal_level=logical` is the only setting that matters — the rest give the demo room
to create its slot. Check it took:

```bash
docker exec postgres-source psql -U replicator -d testdb -tAc 'SHOW wal_level'   # logical
```

Also: Go, `node` with Playwright if you want the dashboard tests, and Docker.

## Before anyone is watching

```bash
bash scripts/demo-validate.sh
```

That is the preflight. It runs the whole demo end to end **both ways** — direct
and across the bus — checks the dashboard holds what the terminal said, and
confirms the two paths produce the same verdict. It ends with either

    16 passed, 0 failed, 0 untested
    The demo is ready.

or a list of what is broken and a non-zero exit.

It checks the **talk track** too, not just the machinery: that Signals really does
show `delete-then-refill` rejected with a reason, and that the incident carries the
recovery point. Those are sentences this document tells you to say out loud, and
until they were checked the runbook could have promised something the live demo
does not produce.

It also runs **negative controls**: a dashboard that is not answering and a bus
that is not answering must both be refused. A harness that cannot detect a broken
demo would report a working one forever, so it proves it can fail before telling
you it passed.

Run it once before the meeting, and again if anything on the machine changed. The
nightly runs it too, so a demo that stops working is noticed without anybody
thinking to check.

If you have no Redis, it says the bus half is **untested** rather than passing
quietly:

```bash
docker run -d -p 6379:6379 redis:7-alpine   # the bus half needs one
```

## Running it

Two terminals.

**Restart terminal 1 immediately before the live run, and make the terminal at
least 140 columns wide.** Both matter more than they look:

- The dashboard keeps everything posted to it. A rehearsal at nine leaves two
  incidents on the board, and the two o'clock run **adds to them** — the room
  opens on a 95% destruction finding from a run nobody saw. `scripts/record-demo.sh`
  guards this for the recording and nothing guards it here.
- The retention sentence is 187 characters. Below ~140 columns it wraps
  mid-word, and it is the line the runbook tells you to read to a DBA.

```bash
# terminal 1 — the dashboard
go run ./cmd/quell-ui
# then open http://localhost:8000

# terminal 2 — the demo, posting each beat to the dashboard as it goes
bash scripts/demo.sh --ui http://localhost:8000
```

It pauses between beats. Press enter to move on. Add `--auto` to run without
pauses, which is what you want when recording.

### Showing the event bus

`--via <redis-url>` sends the evidence across the platform's event bus on its way
to the verdict, which is the topology a real deployment has: an agent publishes,
Quell consumes, and **Quell never learns which engine produced it** — which is
the claim that matters, because it is what makes the same picture work for a
MySQL customer. It does know the source *name*: `source demo` is on screen.

```bash
docker run -d -p 6379:6379 redis:7-alpine
bash scripts/demo.sh --ui http://localhost:8000 --via redis://localhost:6379/0
```

The verdict is identical either way — same finding, same id, byte for byte —
because the id is derived from the evidence and the evidence is the same. What
changes is what you can say about it: with `--via`, the same picture works for a
MySQL customer, and nothing above the bus knows the difference.

**The direct path stays the default on purpose.** It has this runbook, and a
broker misbehaving in front of an audience should cost you a flag rather than the
demo.

## What to say

**Beat 1.** *"An ordinary application schema. Quell watches every committed
transaction through PostgreSQL's built-in logical replication — a publication
and a `pgoutput` slot, the same mechanism any logical subscriber uses.

**Not "the same as a read replica".** A conventional read replica uses PHYSICAL
replication, and a DBA will know that. The claim that survives contact with one
is narrower and still strong: this is a stock PostgreSQL feature, no extension,
nothing installed. Nothing is installed on the database, and it is out of the write
path — it cannot block or slow a commit. What it does cost you is write-ahead log
retention, and the tool tells you that number unprompted."*

That last clause is load-bearing. The unqualified version — *"it cannot slow
anything down"* — is contradicted four paragraphs later by the retention line,
which exists precisely because a slot nobody consumes **can** take a database
down. Say the narrower thing and it sets up the retention beat instead of arming
a DBA against you.

The demo creates the publication and slot in front of you, and drops them at the
end — including when you interrupt it mid-stream. It never creates a slot you did
not watch it create: a slot holds write-ahead log on your primary, so leaving one
behind is the failure mode that gets a tool uninstalled.

**And the preflight tells you what was already there.** If the database is
carrying inactive slots from anything else, they are listed with what each one
holds, before the demo adds its own:

    4 inactive replication slot(s) already on this database:
      dbwatch_slot_1 (6627 MB)
      pgo (5956 MB)
      ...

Reported, never dropped — they belong to somebody. If a DBA is in the room this
is worth pausing on, because it is the hazard itself, live, on the machine in
front of you. And a tool that talks about slot retention while not noticing four
leaked slots under its feet would not deserve to be believed.

Each beat also prints what the replication slot is holding:

    slot quell_demo_1234 holds 869 kB of write-ahead log, status "reserved";
    no cap set (max_slot_wal_keep_size = -1), so no volume will make the
    server raise unreserved or lost by itself

Say it if a DBA is in the room, because it is the question they are actually
asking:

> *"That is what we cost you right now, and the tool tells you unprompted. A
> replication slot nobody consumes holds write-ahead log on your primary — a
> tool that can fill `pg_wal` takes down the database it was hired to protect,
> and you should not have to go looking to find out."*

**Beat 4** is the reason there is more than one detector, and the line to land is
the contrast rather than the finding:

> *"No rows were deleted. But 3,600 invoice rows were changed in one
> transaction, exceeding the customer's declared limit of 400 — and a separate
> detector raised it. A detector that counts removals sees an idle database
> here."*

**The beat now encrypts for real, and the distinction still matters.** It prints
an invoice memo before the transaction and the same memo after, so the room reads
ordinary business text turn into base64 ciphertext. Show that — it is true, and
it is the most visceral second of the demo.

**Then say what Quell proved, and not more.** Quell reports that 3,600 rows
crossed a declared ceiling with nothing deleted. It does **not** report that the
new values are encrypted, and it cannot: the change log carries the bytes but
nothing in Quell reads them. A technical room will draw exactly this distinction,
so draw it first. *"You can see it is encrypted. Quell cannot — proving that is
content analysis, which is Elastio ED's job, and Quell hands it the transaction
to look at."*

The ceiling matters and is worth naming. Quell cannot tell a legitimate migration
from an attacker rewriting the same rows — from the write-ahead log they are the
same evidence — so the customer says which volume is theirs, per table, up front:

```
qw.invoice_lines   20000    a release rewrites these in bulk; allow it
qw.invoices          400    we correct these one at a time; never in bulk
```

Beat 2 rewrites 90 invoices and says nothing. Beat 4 rewrites 3,600 and does not.
If a room asks "so it only works if I configure it" — yes, for this detector, and
the alternative is alerting on every nightly migration. Say that plainly.

**A film of beat 6 on its own.** `bash scripts/record-ed.sh` records
`scripts/demo-ed.sh` — the same story, standalone, in a terminal and without
narration, because the point of that film is the mechanism rather than the
board. It builds its own table, so it does not need the full demo to have run;
it needs a PostgreSQL and the detector. Output: `recordings/ed-in-action.mp4`.

**The detector is ED, at the commit this repository pins** (`third_party/ed`,
the commit the data plane builds `8ball` from). Both demo scripts start it
through `scripts/ed-server.sh`, which pulls
`elastio-database-monitoring-ed:<commit>` as `release-agent.yml` publishes it,
or builds it once from the submodule when that commit is not published yet
(`git submodule update --init third_party/ed`; `elastio/ed` is private), and
stops it on exit. It runs natively on Apple silicon. To show a different ED, set
`QUELL_ED_IMAGE` to any image serving its gRPC contract; to use a detector
already running, set `QUELL_ED_ADDR=host:port`, and it must be able to read the
demo's scratch directory at the same path.

**Beat 6** is the only beat that needs something outside Quell, and it is the one
to slow down for. The table has no declared ceiling — the ordinary state of a
database nobody has finished configuring — so the first verdict is *"I cannot
judge this"*. That is the honest answer, not a failure. Then the values Quell
captured go to Elastio's encryption detector, and the same window, with nothing
configured in between, becomes a HIGH finding.

> *"Same window. Same evidence. Nobody changed a setting between those two
> verdicts — the second one simply knows what the new values are. Quell says what
> happened to the data. The detector says what the data now is. Neither reaches
> that sentence alone."*

**What to be careful about.** The detector is asked about the *values*, not the
rows: Quell gathers one column at a time, decodes whatever encoding the values
travelled in, and sends a sample spread across the window. All three were learned
by measurement, and each one left out makes the beat fail quietly — see
[`design/integration.md`](design/integration.md) 12.8. If the detector is not
installed the beat stops after the first verdict and says so, which is a
legitimate run rather than a broken one.

**Beat 2.** Let it run, then:

> *"Thirteen hundred and eighty rows deleted, and a two-thousand-row table
> truncated and reloaded, plus continuous application traffic. Every one of those
> is a large deletion. None of them is an incident."*

Give the two numbers separately rather than summing them. A TRUNCATE carries no
row count in the replication stream, so Quell reports "1380 rows deleted, and 1
relation truncated" and refuses to add the units — saying "over three thousand"
out loud puts you one screen away from being contradicted by your own tool.

**Do not say "nothing was raised".** A card lands on the board during this beat,
marked `INFO` and `OPEN`, titled *"1380 rows deleted, and 1 relation truncated …
below the 60% reporting threshold"*. It is correct, and it is on the hero
surface, so have a line for it:

> *"It is on the board as INFO, not as an incident — recorded for the evidence
> trail. Silence here is a record, not an absence: every bulk deletion gets a
> record and only some get a finding."*

The terminal says `1380 rows deleted` because that is the count of row-delete
events; the truncated table's 2,000 rows go as a `TRUNCATE`, which carries no row
count in the replication stream at all. Worth knowing before somebody asks why
the two numbers differ.

This is the beat that matters. If someone is going to object, it is here, and the
answer is on screen.

**Beat 3.** After the finding appears:

> *"One transaction. Not an anomaly score — what was destroyed, how much of the
> table, which transaction, and at which position. That position is the recovery
> point: restore to immediately before it."*

Point at the `first …` line of the destruction block, which carries the commit
and its LSN. **Not the last line on screen** — this said "that last line is the
recovery point" and the last line is `posted to the dashboard at …`, with the
position six lines above it.

The terminal prints the reasoning in full, under **benign patterns checked**:

    delete-then-refill   not matched      removed rows were replaced at a ratio
                                          of 0.00, too low to account for the removal

> *"Delete-then-refill was checked and rejected, with the number that decided
> it. The reasoning is on the record, not just the verdict."*

Then click the incident on the dashboard and open **Signals**, which shows the
same discriminators as attributes of the incident:

> *"And it travels with the incident — every discriminator that was considered,
> and how it came out."*

**Say the reasoning line at the terminal, not at Signals.** dbwatch's page draws
each signal as `title || detail` — never both — so the list shows
`delete-then-refill: not matched` and not the sentence explaining it. The record
carries the reason (`/signals` returns it, and `demo-validate` checks for it);
that page does not render it. Claiming otherwise while pointing at three
verdicts is the kind of thing an engineer in the room notices.

**The summary.** The last line of the run is the one worth pausing on:

> *"Every transaction the demo just watched is on a durable record — and that
> record is the file the verdict was computed from, not a log written beside it.
> One committed transaction per line, fsynced before the replication position
> behind it was released. An auditor with no copy of Quell can read it with
> `cat`."*

That is the architecture working as drawn: `docs/design/integration.md` §12 puts
the ledger between the source and the features, and the verdict is judged on
what the ledger holds.

## Against a deployed agent: staging an attack

The demo above runs Quell on one machine. To show the product itself, point
`cmd/tools/quell-attack` at a database a deployed agent is watching, and watch
the finding arrive in the Elastio UI:

```bash
go run ./cmd/tools/quell-attack -dsn "$DSN" -kind encrypt -rows 5000
go run ./cmd/tools/quell-attack -dsn "$DSN" -kind delete  -rows 20000 -percent 90
go run ./cmd/tools/quell-attack -dsn "$DSN" -cleanup     # drop what it created
```

| `-kind` | what it does | what should appear |
|---|---|---|
| `encrypt` | overwrites every data column in place with ciphertext-shaped values | HIGH **Bulk overwrite**, with a **Content analysis** check and the **Encrypted columns** listed (the agent needs `content_analysis` on) |
| `overwrite` | the same rows rewritten with readable text | nothing in the default list: a readable rewrite with no declared limit is undecidable. The negative control for `encrypt` |
| `delete` | deletes `-percent` of the rows in one transaction | HIGH **Bulk deletion** when that is at least 60% of the table |
| `truncate` | truncates the table | **Bulk deletion**, from the table's size |

It only touches tables it creates itself (`quell_attack_<kind>_<time>`), so it
is safe on a shared test database, and it needs `CREATE` on `public` and a
publication that includes new tables. It seeds the table, then waits `-settle`
(75 s) so the agent samples the table's size before the attack; the finding is
judged after a minute of quiet and reaches the UI a minute or two after the
attack commits.

## If something goes wrong

| symptom | cause | do this |
|---|---|---|
| dashboard says **Disconnected**, board empty | browser holding a page from an earlier run | hard reload (`cmd-shift-R`). The server redirects to a fresh URL each start, so this only bites a browser that loaded an older one |
| `dashboard at … is not answering` | `quell-ui` is not running | start terminal 1, or drop `--ui` and run terminal-only |
| `the bus at … is not answering` | no Redis | `docker run -d -p 6379:6379 redis:7-alpine`, or drop `--via` |
| beat 3 says *consumed N events and completed no transaction* | the stream was read from partway through by an earlier run | the events of a half-read transaction are already acknowledged and will not come back; publish the beat again to a fresh stream, or drop `--via` |
| board already shows incidents before you start | a previous run posted them; the dashboard keeps everything | restart terminal 1. There is no other way to clear it |
| the retention line wraps mid-word | terminal narrower than ~140 columns | resize before you start; the sentence is 187 characters |
| dashboard is blank but the preflight passed | `quell-ui` cannot find dbwatch's `web_ui.html` | the preflight only checks `/incidents`, which answers without the page. Pass `-ui <path>` |
| `wal_level is 'replica'` | wrong database | check `docker ps`; the demo needs `postgres-source` |
| beat 2 raises a finding | **stop and say so** | this is the one outcome worth interrupting for. It is the failure the beat exists to rule out, and pretending otherwise in front of this audience would be worse than the failure |

**The terminal is the source of truth.** If the dashboard misbehaves, keep going —
every verdict is printed in terminal 2 as well, and the demo still works without
the board.

## Recording a backup

```bash
bash scripts/record-demo.sh recordings
```

One command, unattended, about a minute. It produces:

| file | what it is |
|---|---|
| `demo.mp4` | terminal and dashboard **side by side**, composed |
| `dashboard.webm` | the browser alone, if you only want the board |
| `terminal.cast` | replay at full fidelity with `asciinema play` |

It starts a dashboard **of its own, on port 8123**, and refuses to record if that
board is not empty — a recording that opens on the finished board cannot tell the
story, and reusing whatever `quell-ui` happened to be running did exactly that.

The browser recording is not a screen capture. It drives the page, waits for each
beat to arrive rather than for a fixed number of seconds, and **clicks through to
Signals** at the end, so the recording carries the talk track instead of a static
list. It also refuses to write a video of a board that never filled.

Make it before the meeting even if you intend to run live: the demo itself takes
about twelve seconds, and the backup costs less than explaining why there isn't
one. Needs `asciinema`, `agg` and `ffmpeg` on top of the prerequisites above —
`agg` is a `cargo install` and is the one most likely to be missing.

## What this demo does not show

Worth knowing before someone asks, and worth keeping accurate: two entries here
were **stale in the modest direction** — the demo did more than they admitted,
and one of them contradicted the talk track four sections above it. A runbook
that understates the product is still a runbook that is wrong, and it is wrong
at the moment somebody asks the question out loud.

- **No recovery-side comparison.** The strongest thing this demo could show is
  a recovery scan reporting *clean* on the same event Quell flags — the database
  intact, the files intact, nothing encrypted, and most of a table gone. That is
  the blind spot the product exists for, and it is asserted here rather than
  shown (#111). It needs to know how that scan is invoked and against what.
- **There is no onset estimate.** The finding says where destruction was *seen*,
  never where it began — a deliberate refusal, not a gap in the demo.
- **Table sizes are counted exactly, not sampled.** The demo counts them before
  *and after* each window, so a wrong denominator cannot pass as silence: if a
  table went from 2000 rows to none while the stream carried 1000 deletions, the
  missing 1000 are reported. A production deployment would sample the catalogue's
  estimate (`pg_class.reltuples`) instead of counting; that sampler is not built,
  and the demo counts (#103).
- **The dashboard is a demo surface.** It is dbwatch's own page with Quell
  answering it directly. The *bus* half of the integration is real — `--via` puts
  the evidence through Redis exactly as a deployment would — but the platform
  emitting signals back into its own incident view is not built. See
  [`design/integration.md`](design/integration.md).
- **The bus publisher is a separate step, not the connector.** With `--via`, the
  connector streams from the live database and writes this window's evidence,
  and `quell-publish` then puts that on Redis. The evidence is live either way —
  it was produced by a real transaction moments earlier in the same run — but a
  deployment would have the connector publish directly rather than in two steps.
- **It runs on one machine.** Docker, a PostgreSQL at `wal_level=logical`, and
  Redis if you want the bus half. There is no hosted instance to point anyone at.
- **The recording is a backup, not the pitch.** `scripts/record-demo.sh` makes one
  unattended, but a recording cannot answer a question from the room. Run it live
  if you can.

### What was here and was false

- *"The demo keeps no ledger at all."* It keeps one, and with `--via` it keeps
  **two** — the connector's, because it acknowledges replication positions, and
  the consumer's, because it judges. The talk track has been saying *"every
  transaction the demo just watched is on a durable record"* while this line
  said the opposite.
- *"Nothing publishes from a live database yet."* The connector streams from a
  live database through real logical replication — a publication and a `pgoutput`
  slot, created in front of the audience and dropped at the end. Written when the
  demo replayed a recorded capture, and left behind when that stopped being true.

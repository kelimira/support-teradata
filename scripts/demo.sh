#!/usr/bin/env bash
# A narrated demo: ordinary database work produces nothing, one destructive
# transaction produces a specific, evidenced finding.
#
# Three beats, in this order deliberately:
#
#   1. seed        a database with realistic volume, and show it
#   2. ordinary    purge, reload, backfill, all with live OLTP beside them
#   3. destruction one transaction, most of a table
#
# Beat 2 matters more than beat 3. Detecting a large deletion is easy; the
# question anyone in the room will actually have is how often this fires on a
# nightly purge. Beat 2 is the answer and it runs first.
#
#   usage: demo.sh [--auto] [--ui <base-url>] [--via <redis-url>] [container] [db] [user]
#
# --ui posts each beat's finding to a running cmd/quell-ui, so the dashboard
# fills in as the demo runs. Without it the demo is terminal-only.
#
# --auto runs without pauses, for recording. macOS has no `timeout`; nothing
# here needs one.
set -uo pipefail

AUTO=0
UI=""
VIA=""
while :; do
  case "${1:-}" in
    --auto) AUTO=1; shift ;;
    --ui)   UI="${2:?--ui needs a base url, e.g. http://localhost:8000}"; shift 2 ;;
    --via)  VIA="${2:?--via needs a redis url, e.g. redis://localhost:6379/0}"; shift 2 ;;
    *)      break ;;
  esac
done

C="${1:-postgres-source}"
DB="${2:-testdb}"
U="${3:-replicator}"

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
WORK="$(mktemp -d)"
# Written by beat 4 when it declares a ceiling; absent until then, which is what
# keeps beats 1-3 free of a configuration the story has not introduced yet.
LIMITS="$WORK/limits.json"
ENCRYPTION=""
# Beat 6's detector: ED's published server (scripts/ed-server.sh), unless
# QUELL_ED_ADDR points at one already running that can read $WORK at the same
# path. Started with the build, so a pull happens before the room is watching.
ED_ADDR="${QUELL_ED_ADDR:-}"
ED_STARTED=""

# The durable evidence record, and it is a beat of the demo rather than
# plumbing. docs/design/integration.md puts the ledger between the source and
# the features: a finding computed from a buffer says "this is what I saw", and
# one computed from the ledger says "this is what is on the record" -- which is
# the sentence a recovery conversation actually needs.
LEDGER="$WORK/evidence.ndjson"

# The consumer's own record, used only with --via. In the bus topology the
# connector and Quell are different components and each keeps what it is
# responsible for.
CONSUMER_LEDGER="$WORK/consumer-evidence.ndjson"
SLOT="quell_demo_$$"
PUB="quell_demo_pub_$$"

# The connector speaks to PostgreSQL over TCP rather than through `docker exec`,
# so it needs a DSN. Derived below from the container's published port, so the
# demo still takes a container name rather than a connection string.
STREAM_DSN=""

cd "$ROOT"

# --- presentation ------------------------------------------------------------

b()    { printf '\n\033[1m%s\033[0m\n' "$*"; }
dim()  { printf '\033[2m%s\033[0m\n' "$*"; }
rule() { printf '\033[2m%s\033[0m\n' "────────────────────────────────────────────────────────────────────────"; }
beat() { rule; printf '\n\033[1;36m  %s\033[0m\n\n' "$*"; }

pause() {
  [ "$AUTO" = "1" ] && { sleep 1; return; }
  printf '\n\033[2m  [enter to continue]\033[0m'
  read -r _ </dev/tty || true
  printf '\n'
}

psql()  { docker exec -i -e PGOPTIONS='-c client_min_messages=warning' "$C" psql -U "$U" -d "$DB" -v ON_ERROR_STOP=1 -q "$@"; }
psqlt() { psql -t -A "$@"; }

cleanup() {
  psqlt -c "SELECT pg_drop_replication_slot('$SLOT') FROM pg_replication_slots WHERE slot_name='$SLOT'" >/dev/null 2>&1
  psql -c "DROP PUBLICATION IF EXISTS $PUB" >/dev/null 2>&1
  [ -n "$ED_STARTED" ] && bash "$HERE/ed-server.sh" stop
  rm -rf "$WORK"
}
trap cleanup EXIT

# EXACT counts, not n_live_tup estimates.
#
# A production deployment would use an estimate -- counting is a full scan and
# nothing should trigger one on a customer's primary on a schedule. But the
# estimate is wrong in both directions within seconds (#103): on this very
# database it reported 40,000 rows for a table an exact count put at 18,890.
# A demo that quotes one number in beat 1 and a different one in beat 3 loses
# the room over a defect it is not there to demonstrate. Counting is cheap here
# and the difference is stated in the summary rather than hidden.
sizes() {
  psqlt -c "
    SELECT '{' || string_agg(format('%s:%s', to_json('qw.'||table_name), cnt), ',') || '}'
    FROM (
      SELECT table_name,
             (xpath('/row/c/text()',
               query_to_xml(format('SELECT count(*) AS c FROM qw.%I', table_name),
                            false, true, '')))[1]::text::bigint AS cnt
      FROM information_schema.tables WHERE table_schema = 'qw'
    ) t WHERE cnt > 0"
}

show_sizes() {
  psql -c "
    SELECT table_name AS \"table\", cnt AS rows
    FROM (
      SELECT table_name,
             (xpath('/row/c/text()',
               query_to_xml(format('SELECT count(*) AS c FROM qw.%I', table_name),
                            false, true, '')))[1]::text::bigint AS cnt
      FROM information_schema.tables WHERE table_schema = 'qw'
    ) t WHERE cnt > 0 ORDER BY cnt DESC LIMIT 6"
}

# Drain the slot into a verdict. Prints whatever Quell says and returns its
# exit code: 0 silent, 2 finding, 3 undecidable.
verdict() {
  local label="$1" before="$2"

  # Sizes AFTER the window, taken before the slot is drained so nothing in the
  # window is still arriving.
  #
  # A before-sample alone cannot tell a small deletion from a large one against
  # a denominator that was wrong: 1000 rows removed from a table declared at
  # 2000 is 50% and below the threshold, whether the table now holds 1000 rows
  # or none (issue #103). The pair can. If 2000 became 0 while the stream
  # carried 1000 deletions, 1000 rows left with nothing to explain them, and
  # internal/enrich says so.
  #
  # It also covers what the stream structurally cannot see. PostgreSQL does not
  # replicate DDL, so a dropped partition removes every row and produces ZERO
  # events -- absence of evidence and evidence of absence are otherwise
  # indistinguishable, and one of them is an attack.
  local after="$WORK/$label.after.json"
  sizes > "$after"

  # THE REAL CONNECTOR: the binary protocol, the relation's own key flags, and
  # the three-state contract intact. This used to run capture-stream.sh and
  # parse its text with quell-capture -- a command whose own doc comment says
  # "MEASUREMENT INSTRUMENT, NOT THE CONNECTOR".
  # stderr to a file rather than into the awk pipeline: the connector also
  # reports what its replication slot is costing the database, and piping
  # everything into awk swallowed that line. "This is what I cost you" is the
  # sentence a DBA watching a new tool wants, and an unconsumed slot filling
  # pg_wal is the failure that gets one uninstalled.
  #
  # AND ITS EXIT CODE IS CHECKED. Redirecting stderr to surface the retention
  # line also made every connector failure invisible: this script runs with
  # `set -uo pipefail` and no `-e`, so a failed stream left $txns empty, printed
  # "  transaction(s) observed", and the beat then failed on a missing NDJSON
  # file -- reporting an unexplained exit 1 with the actual reason sitting
  # unread in a log nobody printed.
  local txns rc
  "$WORK/quell-stream" -dsn "$STREAM_DSN" -slot "$SLOT" -publication "$PUB" \
    -source "demo" -ledger "$LEDGER" -out "$WORK/$label.ndjson" 2> "$WORK/$label.stream.log"
  rc=$?
  if [ "$rc" -ne 0 ]; then
    printf '\033[1;31m  the connector failed (exit %s). It said:\033[0m\n' "$rc"
    sed 's/^/    /' "$WORK/$label.stream.log"
    return "$rc"
  fi

  # A stream that reported no transactions is not a beat that ran. Silence here
  # is the connector having produced nothing, not the database having been
  # quiet -- the beats each commit their own traffic before this is called.
  txns=$(awk '/^streamed [0-9]+ committed/{print $2}' "$WORK/$label.stream.log")
  if [ -z "$txns" ]; then
    printf '\033[1;31m  the connector printed no transaction count. It said:\033[0m\n'
    sed 's/^/    /' "$WORK/$label.stream.log"
    return 1
  fi
  dim "  $txns transaction(s) observed"
  local slotline
  slotline=$(sed -n 's/^retention: //p' "$WORK/$label.stream.log" | head -1)
  # No "slot: " prefix -- the connector's own sentence already begins "slot X",
  # and prefixing produced "slot: slot quell_demo_1234 holds ..." on screen.
  [ -n "$slotline" ] && dim "  $slotline"
  echo
  # With --via, the evidence crosses the platform's event bus on its way to the
  # verdict, which is the topology a deployment actually has: an agent
  # publishes, Quell consumes, and Quell never learns which engine produced it.
  #
  # The direct path stays the default ON PURPOSE. It has a runbook, and a
  # broker that misbehaves in front of an audience should cost a flag rather
  # than the demo.
  # The customer's rewrite ceiling, once beat 4 has declared one. The overwrite
  # detector reaches no verdict without it by design: from the write-ahead log a
  # legitimate migration and an attacker rewriting the same rows are the same
  # evidence, and only the customer can say which volume is theirs.
  # Expanded as ${ceiling[@]+"${ceiling[@]}"} at every use. bash 3.2 -- which is
  # what macOS ships -- treats "${empty[@]}" under `set -u` as an unbound
  # variable and kills the script, and the EXIT trap then removes $WORK so every
  # later beat fails on a missing file rather than on the real cause.
  local ceiling=()
  if [ -f "$LIMITS" ]; then
    ceiling=(-limits "$LIMITS")
  fi
  # A content analyser's verdicts, once beat 6 has obtained any. Same
  # expansion guard as `ceiling` above, and for the same bash 3.2 reason.
  local seen=()
  if [ -n "$ENCRYPTION" ] && [ -f "$ENCRYPTION" ]; then
    seen=(-encryption "$ENCRYPTION")
  fi

  local read_from=()
  if [ -n "$VIA" ]; then
    if ! "$WORK/quell-publish" -bus "$VIA" -source-db "demo" < "$WORK/$label.ndjson"; then
      echo "  could not publish to the bus at $VIA"
      return 1
    fi
    read_from=(-bus "$VIA" -bus-idle 2s)
    dim "  consuming from the bus rather than the file"
  else
    read_from=()
  fi

  if [ ${#read_from[@]} -gt 0 ]; then
    # A LEDGER ON THE CONSUMER SIDE, which is where the diagram puts it in this
    # topology. §12 draws the bus feeding Quell, and Quell keeping the record it
    # judges from. The connector keeps its own because it ACKNOWLEDGES, and the
    # rule for acknowledging is that the evidence is durably accepted first --
    # so in the bus topology there are two records for two reasons, not one
    # record in two places.
    "$WORK/quell" -source "demo" "${read_from[@]}" -ledger "$CONSUMER_LEDGER" \
      -sizes-counted -sizes "$before" -sizes-after "$after" ${ceiling[@]+"${ceiling[@]}"} \
      ${seen[@]+"${seen[@]}"} | tee "$WORK/$label.out"
  else
    "$WORK/quell" -source "demo" -sizes-counted -sizes "$before" -sizes-after "$after" ${ceiling[@]+"${ceiling[@]}"} \
      ${seen[@]+"${seen[@]}"} < "$WORK/$label.ndjson" | tee "$WORK/$label.out"
  fi
  local code="${PIPESTATUS[0]}"

  # Put the same finding on the dashboard, if one is running.
  #
  # A second run rather than a parse of the first: quell emits either a report
  # or JSON, not both, and the finding is deterministic by design -- its id is
  # "derived from the evidence, never random and never a clock" -- so the two
  # runs describe the same thing. Parsing the human report to rebuild the JSON
  # would be inventing a second encoder for no reason.
  if [ -n "$UI" ]; then
    # From the FILE even when --via is set: the events have already been
    # consumed off the stream, and a second read would find nothing. The two
    # runs agree because the finding is derived from the evidence, and the
    # evidence is the same either way -- proven byte for byte.
    # THE SAME CONFIGURATION, or the two runs describe different things. The
    # comment above is only true while both invocations are given the same
    # inputs, and the ceiling was missing here: the terminal showed a HIGH
    # rewrite finding and the dashboard showed "no rewrite limit is declared",
    # from the same evidence, in the same run.
    "$WORK/quell" -source "demo" -json -sizes-counted -sizes "$before" -sizes-after "$after" \
      ${ceiling[@]+"${ceiling[@]}"} ${seen[@]+"${seen[@]}"} < "$WORK/$label.ndjson" > "$WORK/$label.json" 2>/dev/null
    if curl -fsS -XPOST --data-binary @"$WORK/$label.json" "$UI/ingest" >/dev/null 2>&1; then
      dim "  posted to the dashboard at $UI"
    else
      # Loud, not fatal. A dashboard that quietly stopped updating mid-demo is
      # worse than one that never started: the board keeps showing the previous
      # beat and looks like a detector that missed the attack.
      printf '\033[1;31m  could not post to the dashboard at %s — it will not show this beat\033[0m\n' "$UI"
    fi
  fi

  return "$code"
}

# --- preflight ---------------------------------------------------------------
#
# Everything that can fail is checked here, before an audience is watching.

b "Preflight"

command -v docker >/dev/null || { echo "  docker not found"; exit 1; }
docker inspect "$C" >/dev/null 2>&1 || { echo "  container '$C' is not running"; exit 1; }

wal=$(psqlt -c "SHOW wal_level" 2>/dev/null)
[ "$wal" = "logical" ] || { echo "  wal_level is '$wal', needs 'logical'"; exit 1; }

# The connector connects over TCP, so find the port the container publishes.
# Discovered rather than configured: the demo's argument is a container name,
# and asking for a DSN as well would be two ways to say the same thing that can
# disagree.
port=$(docker port "$C" 5432/tcp 2>/dev/null | head -1 | sed 's/.*://')
if [ -z "$port" ]; then
  echo "  container '$C' does not publish port 5432, so the connector cannot reach it."
  echo "  the demo streams through the replication protocol, which needs a TCP connection."
  exit 1
fi
pw=$(docker inspect "$C" --format '{{range .Config.Env}}{{println .}}{{end}}' 2>/dev/null |
     sed -n 's/^POSTGRES_PASSWORD=//p' | head -1)
STREAM_DSN="postgres://$U:${pw:-postgres}@127.0.0.1:$port/$DB?sslmode=disable"
dim "  connector will stream from 127.0.0.1:$port"
dim "  $C · $DB · wal_level=$wal"

# WHAT IS ALREADY ON THIS DATABASE, before we add anything to it.
#
# The talk track promises the demo "never creates a slot you did not watch it
# create", because a slot holds write-ahead log on the primary and leaving one
# behind is the failure mode that gets a tool uninstalled. That promise is about
# OUR slot. It says nothing about what is already there -- and on the machine
# this was written on, four abandoned slots from earlier experiments were
# holding 6.5 GB of pg_wal between them.
#
# So say so. It is the product's own central hazard, sitting on the database the
# demo is about to run against, and a tool that talks about slot retention while
# not noticing four leaked slots under its feet is not credible. Reported, never
# dropped: these belong to somebody, and deciding that for them is exactly the
# behaviour a DBA is watching for.
existing=$(psqlt -c "SELECT slot_name || ' (' || pg_size_pretty(pg_current_wal_lsn() - restart_lsn) || ')' FROM pg_replication_slots WHERE NOT active ORDER BY pg_current_wal_lsn() - restart_lsn DESC" 2>/dev/null)
if [ -n "$existing" ]; then
  n=$(printf '%s\n' "$existing" | grep -c .)
  printf '\033[1;33m  %s inactive replication slot(s) already on this database:\033[0m\n' "$n"
  printf '%s\n' "$existing" | sed 's/^/    /'
  dim "    not ours and not dropped — but this is the retention hazard, live, before we start"
fi

# Prebuilt, deliberately: `go run` returns its own exit code rather than the
# program's, which turns a finding into an indistinguishable error.
go build -o "$WORK/quell" ./cmd/quell || exit 1
go build -o "$WORK/quell-stream" ./cmd/quell-stream || exit 1
go build -o "$WORK/quell-classify" ./cmd/quell-classify || exit 1
go build -o "$WORK/quell-ask-ed" ./cmd/quell-ask-ed || exit 1
# Not fatal: without a detector, beat 6 stops at the honest answer and says why.
if [ -z "$ED_ADDR" ] && bash "$HERE/ed-server.sh" start "$WORK" 2>"$WORK/ed-server.log"; then
  ED_STARTED=1; ED_ADDR="127.0.0.1:${QUELL_ED_PORT:-50051}"
fi
if [ -n "$VIA" ]; then
  go build -o "$WORK/quell-publish" ./cmd/quell-publish || exit 1
fi
dim "  binaries built"

# Preflight the bus the same way the dashboard is preflighted: before an
# audience, not at beat 2.
if [ -n "$VIA" ]; then
  if "$WORK/quell-publish" -bus "$VIA" -source-db "demo" -ping -quiet 2>/dev/null; then
    dim "  bus reachable at $VIA"
  else
    echo "  the bus at $VIA is not answering."
    echo "  start one with:  docker run -d -p 6379:6379 redis:7-alpine"
    echo "  or drop --via to run without one."
    exit 1
  fi
fi

if [ -n "$UI" ]; then
  if curl -fsS -o /dev/null "$UI/incidents" 2>/dev/null; then
    dim "  dashboard reachable at $UI"

    # AND THE PAGE ITSELF LOADS, not just the API.
    #
    # quell-ui serves dbwatch's web_ui.html from a path outside this repo, and
    # answers /incidents whether or not it found the file -- so the check above
    # passes while / returns 404 and the browser shows nothing. On any machine
    # without that file the preflight said "the demo is ready" and the screen
    # was blank.
    #
    # FATAL FOR A PERSON, A WARNING FOR A HARNESS. CI has no copy of that page
    # and never will -- it is dbwatch's file, deliberately not vendored -- so
    # demo-validate sets QUELL_DEMO_PAGE_OPTIONAL and tests the API path, which
    # is the half it can test. The browser is the nightly's Dashboard UI job,
    # which SKIPS for the same reason and says so rather than passing.
    #
    # Making this fatal everywhere took that job from 16/16 to 2 passed,
    # 12 failed on the first nightly after it landed.
    if ! curl -fsS -o /dev/null -L "$UI/" 2>/dev/null; then
      if [ "${QUELL_DEMO_PAGE_OPTIONAL:-0}" = "1" ]; then
        printf '\033[1;33m  the dashboard PAGE does not load at %s/ — API only\033[0m\n' "$UI"
        dim "    dbwatch's web_ui.html is not on this machine; the browser half is untested here"
      else
        echo "  the dashboard API answers but the PAGE does not load at $UI/."
        echo "  quell-ui serves dbwatch's demo/web_ui.html from outside this repo;"
        echo "  pass its path with:  go run ./cmd/quell-ui -ui /path/to/web_ui.html"
        exit 1
      fi
    fi

    # A board that already holds incidents opens the demo on somebody else's
    # answer. The recorder refuses outright; here it is a warning, because a
    # rehearsal's leftovers are a judgement call and the run is still valid.
    held=$(curl -fsS "$UI/incidents" 2>/dev/null | tr ',' '\n' | grep -c '"id"' || true)
    if [ "${held:-0}" -gt 0 ]; then
      printf '\033[1;33m  the dashboard already holds %s incident(s) from an earlier run\033[0m\n' "$held"
      dim "    restart terminal 1 to clear it — the board keeps everything posted to it"
    fi
  else
    echo "  dashboard at $UI is not answering."
    echo "  start it with:  go run ./cmd/quell-ui"
    echo "  or drop --ui to run without one."
    exit 1
  fi
fi

# --- the customer's ceilings ----------------------------------------------------
#
# Declared BEFORE anything runs, because that is when a customer declares them
# and because a ceiling written after the fact is not a ceiling. Two tables, two
# very different sentences about the same database:
#
#   qw.invoice_lines  a release rewrites these in bulk; allow it
#   qw.invoices       we correct these one at a time; we never bulk-edit them
#
# The overwrite detector reaches no verdict without them, by design: from the
# write-ahead log a legitimate migration and an attacker rewriting the same rows
# are the same evidence, and only the customer can say which volume is theirs.
#
# The same file carries what a table should RECEIVE. qw.exports is a staging
# table: the application writes to it a handful of rows at a time, never in
# bulk. One line per table, and only the kinds the customer has an opinion on.
cat > "$LIMITS" <<'JSON'
{
  "qw.invoices":      {"rewritten": 400},
  "qw.invoice_lines": {"rewritten": 20000},
  "qw.exports":       {"copied": 100}
}
JSON

# --- beat 1: seed ------------------------------------------------------------

beat "1 · A database with work in it"

psql < "$HERE/workload.sql" >/dev/null 2>&1
show_sizes
dim "
  An ordinary application schema: an event log, invoices and their lines,
  sessions, a cart. Quell is
  about to watch every committed transaction on it, through the same logical
  replication PostgreSQL ships with — a publication and a pgoutput slot, the
  same mechanism a logical subscriber uses. Nothing is installed on the
  database."

# A PUBLICATION AND A PGOUTPUT SLOT, which is what a deployment creates.
psql -c "CREATE PUBLICATION $PUB FOR ALL TABLES" >/dev/null 2>&1
psqlt -c "SELECT pg_create_logical_replication_slot('$SLOT','pgoutput')" >/dev/null
dim "  publication '$PUB' and pgoutput slot '$SLOT' created — Quell is now watching"

pause

# --- beat 2: ordinary work ---------------------------------------------------

beat "2 · Ordinary work — a purge, a reload, a backfill, with live traffic"

BEFORE_BENIGN="$WORK/benign.before.json"
sizes > "$BEFORE_BENIGN"

dim "  running, with ordinary OLTP committing throughout..."

# Background application traffic: inserts, updates, and the small scattered
# deletes every application performs continuously.
psql -c "DO \$\$ BEGIN
  FOR i IN 1..90 LOOP
    INSERT INTO qw.events (payload) VALUES ('live-' || i); COMMIT;
    UPDATE qw.invoices SET total = total + 1 WHERE id = 1 + (i % 4000); COMMIT;
    DELETE FROM qw.sessions WHERE id IN (SELECT id FROM qw.sessions ORDER BY expires LIMIT 2);
    COMMIT;
  END LOOP; END \$\$;" >/dev/null 2>&1 &
bg=$!

# A batched retention purge — the shape most likely to look like an attack.
psql -c "DO \$\$ BEGIN
  FOR i IN 1..12 LOOP
    DELETE FROM qw.events WHERE id IN (SELECT id FROM qw.events ORDER BY id LIMIT 100);
    COMMIT; PERFORM pg_sleep(0.02);
  END LOOP; END \$\$;" >/dev/null 2>&1

# An ETL truncate-and-reload, in one transaction.
psql -c "BEGIN;
  TRUNCATE qw.dim_product;
  INSERT INTO qw.dim_product (id, name) SELECT g, 'prod-' || g FROM generate_series(1, 2000) g;
  COMMIT;" >/dev/null 2>&1

# A migration backfill.
psql -c "DO \$\$ BEGIN
  FOR i IN 1..4 LOOP
    UPDATE qw.invoice_lines SET detail = detail || '-v2'
      WHERE id BETWEEN (i-1)*500 + 1 AND i*500;
    COMMIT;
  END LOOP; END \$\$;" >/dev/null 2>&1

wait $bg 2>/dev/null

verdict benign "$BEFORE_BENIGN"
benign_code=$?

echo
if [ "$benign_code" -eq 0 ]; then
  # NOT "Nothing raised." docs/DEMO.md tells the presenter, in bold, not to say
  # that sentence -- because an INFO card DOES land on the board during this
  # beat, and a room that sees it while hearing "nothing was raised" has caught
  # the demo contradicting itself. The script was saying the forbidden line out
  # loud, on screen, four lines above the runbook's correction.
  printf '\033[1;32m  No finding. Recorded, not raised.\033[0m\n'
  dim "
  1380 rows deleted and a 2,000-row table truncated — a retention purge, a table
  truncated and reloaded, a backfill, and continuous application traffic. Every
  one of them is a large deletion. None of them is an incident, and Quell said
  so."
else
  printf '\033[1;31m  Unexpected: the benign phase produced exit %s.\033[0m\n' "$benign_code"
  dim "  That is worth stopping for — it is the failure this beat exists to rule out."
fi

pause

# --- beat 3: the destruction -------------------------------------------------

beat "3 · One transaction"

BEFORE_ATTACK="$WORK/attack.before.json"
sizes > "$BEFORE_ATTACK"

rows=$(psqlt -c "SELECT count(*) FROM qw.events")
# A deliberate share rather than a fixed row count, so the story reads the same
# whatever the benign phase left behind. A fixed LIMIT once removed 100% because
# the purge had already taken the rest.
victim=$(( rows * 95 / 100 ))
dim "  qw.events currently holds $rows rows"
echo

docker exec -i "$C" psql -U "$U" -d "$DB" -q -v ON_ERROR_STOP=1 -v n="$victim" >/dev/null 2>&1 <<'SQL'
BEGIN;
DELETE FROM qw.events WHERE id IN (SELECT id FROM qw.events ORDER BY id LIMIT :n);
COMMIT;
SQL

after=$(psqlt -c "SELECT count(*) FROM qw.events")
printf '  \033[1;31mqw.events now holds %s rows\033[0m\n\n' "$after"

verdict attack "$BEFORE_ATTACK"
attack_code=$?

echo
if [ "$attack_code" -eq 2 ]; then
  dim "
  Not an anomaly score. What was destroyed, how much of the table, in which
  transaction, at which position, and which benign explanations were considered
  and rejected. That last line is the recovery point."
else
  printf '\033[1;31m  Unexpected: the destruction produced exit %s, not a finding.\033[0m\n' "$attack_code"
fi

# --- beat 4: nothing is deleted ----------------------------------------------
#
# The second detector, and the reason there is more than one. An in-place
# rewrite removes nothing, so a detector that counts removals sees an idle
# database. This beat is the one that would be invisible without it.
#
# The rewrite is REAL ENCRYPTION -- gen_random_bytes through the same column the
# room just read -- so the beat can show the data becoming unreadable. What Quell
# reports is still a CONFIGURED CEILING CROSSED, not "these values are
# encrypted": that second sentence needs content analysis, and the change log
# does not carry it. The gap is deliberate and is what Elastio ED would close.

beat "4 · Nothing is deleted"

BEFORE_REWRITE="$WORK/rewrite.before.json"
sizes > "$BEFORE_REWRITE"

invoices=$(psqlt -c "SELECT count(*) FROM qw.invoices")
# The customer's own sentence: "we correct invoices one at a time; we never
# bulk-edit them." Declared BEFORE the rewrite, because a ceiling written after
# the fact is not a ceiling.
dim "  qw.invoices holds $invoices rows"
dim "  the ceiling declared before any of this ran: 400 rewritten rows per window"
dim "  beat 2 rewrote 90 of them and said nothing"
echo

targets=$(( invoices * 9 / 10 ))
before_memo=$(psqlt -c "SELECT left(memo, 52) FROM qw.invoices ORDER BY id LIMIT 1")
dim "  one invoice, as it reads right now:"
printf '    %s\n\n' "$before_memo"

docker exec -i "$C" psql -U "$U" -d "$DB" -q -v ON_ERROR_STOP=1 -v n="$targets" >/dev/null 2>&1 <<'SQL'
BEGIN;
UPDATE qw.invoices
   SET memo = encode(gen_random_bytes(96), 'base64')
 WHERE id IN (SELECT id FROM qw.invoices ORDER BY id LIMIT :n);
COMMIT;
SQL

after_memo=$(psqlt -c "SELECT left(memo, 52) FROM qw.invoices ORDER BY id LIMIT 1")
dim "  the same invoice, one transaction later:"
printf '    \033[1;31m%s\033[0m\n\n' "$after_memo"

still=$(psqlt -c "SELECT count(*) FROM qw.invoices")
printf '  \033[1;31mqw.invoices still holds %s rows — every one of them\033[0m\n\n' "$still"

verdict rewrite "$BEFORE_REWRITE"
rewrite_code=$?

echo
if [ "$rewrite_code" -eq 2 ]; then
  dim "
  Read the first verdict again: nothing was destroyed. That is correct, and it
  is why one detector is not enough — a detector that counts removals sees an
  idle database here.

  Say what this shows and not more: 3,600 invoice rows were CHANGED in one
  transaction, crossing a limit the customer declared before the run. It does
  not show encryption. Proving that the new contents are ciphertext is
  Elastio ED's job, and Quell hands it the transaction to look at."
else
  printf '\033[1;31m  Unexpected: the rewrite produced exit %s, not a finding.\033[0m\n' "$rewrite_code"
fi

# --- beat 5: nothing is destroyed at all -------------------------------------
#
# The third detector, and the narrowest claim of the three. Quell cannot see a
# SELECT -- the write-ahead log carries writes -- so this is not exfiltration
# detection. It is the COPY LANDING, which is the step that has to happen before
# bulk data leaves a database.

beat "5 · Nothing is destroyed at all"

BEFORE_COPY="$WORK/copy.before.json"
psql -c "CREATE TABLE IF NOT EXISTS qw.exports (id bigserial PRIMARY KEY, payload text)" >/dev/null 2>&1
sizes > "$BEFORE_COPY"

dim "  qw.exports is a staging table; the customer declared a ceiling of 100 rows"
echo

docker exec -i "$C" psql -U "$U" -d "$DB" -q -v ON_ERROR_STOP=1 >/dev/null 2>&1 <<'SQL'
BEGIN;
INSERT INTO qw.exports (payload)
SELECT detail FROM qw.invoice_lines LIMIT 20000;
COMMIT;
SQL

copied_rows=$(psqlt -c "SELECT count(*) FROM qw.exports")
printf '  \033[1;31mqw.exports now holds %s rows — copied from qw.invoice_lines in one transaction\033[0m\n\n' "$copied_rows"

verdict copy "$BEFORE_COPY"
copy_code=$?

echo
if [ "$copy_code" -eq 2 ]; then
  dim "
  Nothing was deleted and nothing was rewritten. Rows were COPIED into a table
  the customer said should never take a bulk load.

  Say the limit out loud: Quell cannot see the SELECT that filled it. The
  write-ahead log carries writes, so a read leaves no trace in it. What it sees
  is the copy landing — which is the step that has to happen before bulk data
  leaves a database."
else
  printf '\033[1;31m  Unexpected: the copy produced exit %s, not a finding.\033[0m\n' "$copy_code"
fi

# --- beat 6: the ceiling nobody declared -------------------------------------
#
# THE BEAT THAT NEEDS SOMETHING OUTSIDE QUELL. Every beat before this one is
# Quell alone. This one is the case Quell cannot finish by itself, shown twice:
# the same window, judged first as Quell can judge it today and then with a
# content analyser's answer in hand.
#
# qw.customers has no declared ceiling ON PURPOSE. That is the ordinary state
# of a database nobody has finished configuring, and it is where the overwrite
# detector is blind by construction -- from the write-ahead log a migration and
# an attack are the same evidence, so the honest verdict is "I cannot judge
# this". Reading the values is what separates them, and reading values is not
# something the change log can do.
#
# The beat is SKIPPED, not faked, when the detector is not installed.

beat "6 · The ceiling nobody declared"

BEFORE_ENC="$WORK/enc.before.json"
sizes > "$BEFORE_ENC"

customers=$(psqlt -c "SELECT count(*) FROM qw.customers")
dim "  qw.customers holds $customers rows, and no ceiling was ever declared for it"
dim "  every table in a real database starts out like this"
echo

before_name=$(psqlt -c "SELECT name FROM qw.customers ORDER BY id LIMIT 1")
psql -c "UPDATE qw.customers SET name = encode(gen_random_bytes(64), 'base64')" >/dev/null 2>&1
after_name=$(psqlt -c "SELECT left(name, 44) FROM qw.customers ORDER BY id LIMIT 1")
dim "  one customer, before and after a single transaction:"
printf '    %s\n' "$before_name"
printf '    \033[1;31m%s\033[0m\n\n' "$after_name"

# FIRST, AS QUELL CAN JUDGE IT TODAY. Not posted to the board: the board is
# where the finding goes, and this run is the argument for why there is not one
# yet.
saved_ui="$UI"; UI=""
verdict encrypted "$BEFORE_ENC"
UI="$saved_ui"

dim "
  That is the honest answer and it is not a good one. Nothing was deleted, the
  rewrite is real, and Quell has no basis to call it an attack — a release
  rewriting the same rows produces the same evidence."
echo

# SECOND, WITH THE CONTENT LOOKED AT. quell-classify gathers the values the
# window wrote -- two gates, cheapest first: the relation was rewritten in
# place, and one column accumulated enough for an analyser to judge -- and
# writes them where the analyser reads. Quell itself never calls out.
"$WORK/quell-classify" -out "$WORK/blobs" < "$WORK/encrypted.ndjson" 2>/dev/null
if [ -n "$ED_ADDR" ] && "$WORK/quell-ask-ed" -ed "$ED_ADDR" \
      "$WORK/blobs/manifest.json" > "$WORK/verdicts.json" 2>"$WORK/ask-ed.log"; then
  cols=$(python3 -c "
import json;d=json.load(open('$WORK/verdicts.json'))
enc=[x for x in d if x['classification']=='ENCRYPTED']
print(f\"{len(d)} column(s) examined, {len(enc)} encrypted: \" + ', '.join(x['relation']+'.'+x['column'] for x in enc))
" 2>/dev/null)
  dim "  the values were handed to Elastio's encryption detector"
  dim "  $cols"
  echo

  ENCRYPTION="$WORK/verdicts.json"
  "$WORK/quell" -source "demo" -sizes-counted -sizes "$BEFORE_ENC" \
    -sizes-after "$WORK/encrypted.after.json" -encryption "$ENCRYPTION" \
    < "$WORK/encrypted.ndjson" | tee "$WORK/encrypted2.out"
  enc_code="${PIPESTATUS[0]}"
  if [ -n "$UI" ]; then
    "$WORK/quell" -source "demo" -json -sizes-counted -sizes "$BEFORE_ENC" \
      -sizes-after "$WORK/encrypted.after.json" -encryption "$ENCRYPTION" \
      < "$WORK/encrypted.ndjson" > "$WORK/encrypted2.json" 2>/dev/null
    curl -fsS -XPOST --data-binary @"$WORK/encrypted2.json" "$UI/ingest" >/dev/null 2>&1 \
      && dim "  posted to the dashboard at $UI"
  fi
  ENCRYPTION=""
  echo
  if [ "$enc_code" -eq 2 ]; then
    dim "
  The same window. The same evidence. Nothing was configured between the two
  verdicts — the second one simply knows what the new values are.

  This is the seam: Quell says what happened to the data, the detector says
  what the data now is, and neither can reach that sentence alone."
  else
    printf '\033[1;31m  Unexpected: with the verdict in hand this produced exit %s.\033[0m\n' "$enc_code"
  fi
else
  dim "  the encryption detector is not reachable here, so this beat stops at
  the honest answer above. scripts/ed-server.sh runs it; QUELL_ED_ADDR points
  at one already running."
  for log in "$WORK/ed-server.log" "$WORK/ask-ed.log"; do
    [ -s "$log" ] && sed 's/^/    /' "$log"
  done
fi

pause

# --- summary -----------------------------------------------------------------

rule
b "Summary"
printf '  ordinary work (purge · reload · backfill · live traffic)   %s\n' \
  "$([ "$benign_code" -eq 0 ] && printf 'no finding — recorded as INFO' || printf "exit $benign_code")"
share=$(grep -oE 'up to [0-9.]+% of a single relation' "$WORK/attack.out" 2>/dev/null | head -1)
printf '  one destructive transaction                               %s\n' \
  "$([ "$attack_code" -eq 2 ] && printf 'FINDING, %s' "${share:-see above}" || printf "exit $attack_code")"
printf '  one transaction that deleted nothing                      %s\n' \
  "$([ "$rewrite_code" -eq 2 ] && printf 'FINDING, rows rewritten in place' || printf "exit $rewrite_code")"
printf '  one transaction that destroyed nothing                    %s\n' \
  "$([ "$copy_code" -eq 2 ] && printf 'FINDING, bulk copy into a staging table' || printf "exit $copy_code")"
echo

# The record, as a beat. This is the sentence a recovery conversation needs:
# not "the tool said so" but "here is what is on file, and you can read it
# without the tool".
if [ -s "$LEDGER" ]; then
  printf '  %-58s %s\n' "durable evidence on the record" "$(wc -l < "$LEDGER" | tr -d ' ') transaction(s)"
  dim "
  That record is the file the verdict was computed from, not a log written
  beside it. It is NDJSON, one committed transaction per line, fsynced before
  the position behind it was released — so a restart resumes rather than
  forgets, and an auditor with no copy of Quell can still read it:"
  echo
  head -c 200 "$LEDGER" | sed 's/^/    /'
  printf '…\n'
fi
echo
dim "  Table sizes were counted exactly before each window and supplied to Quell.
  Nothing in the tree samples them automatically yet, and the estimate a
  production deployment would use is an estimate, not a count."
rule

# Beat 4 is in the contract too. A demo that silently stopped catching the
# in-place rewrite would otherwise exit 0 and look fine.
[ "$benign_code" -eq 0 ] && [ "$attack_code" -eq 2 ] && [ "$rewrite_code" -eq 2 ] && [ "$copy_code" -eq 2 ] && exit 0
exit 1

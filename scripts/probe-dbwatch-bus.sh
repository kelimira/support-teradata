#!/usr/bin/env bash
# Reproduces the measurements in docs/design/integration.md 12.5.1 and 12.6.2.
#
# Those two sections replaced claims that were WRONG -- the connector was said to
# supply an actor it does not supply, and a dead consumer's events were said to be
# redelivered when they are lost permanently. A correction is only worth as much as
# its evidence, so the evidence is a script rather than a number someone reported.
#
# MANUAL, NOT CI, DELIBERATELY. It needs a dbwatch checkout, a live PostgreSQL and
# a live Redis, and Quell must not depend on any of them -- the whole point of the
# bus boundary is that Quell does not reach into the platform's source tree. It is
# run by hand when the numbers are in doubt.
#
#   usage: DBWATCH_SRC=~/personal/greg/dbwatch scripts/probe-dbwatch-bus.sh
#
# Requires python3.10+ (the platform's models use `str | None`), a PostgreSQL with
# wal_level=logical, and Redis. Every prerequisite is checked before anything runs:
# a probe that skips silently would be the failure it exists to catch.
set -uo pipefail

# Every section records its own verdict, and the script exits non-zero if any
# failed. `set -e` is deliberately NOT used: a section that cannot run should
# not stop the ones after it -- the PostgreSQL half is useful when Redis is
# down. But a section that fails must not be reported as a clean run, which is
# what happened when this was first written: a python traceback scrolled past
# and the script exited 0.
failures=0
section_failed() { failures=$((failures + 1)); }

SRC="${DBWATCH_SRC:-$HOME/personal/greg/dbwatch}"
C="${PG_CONTAINER:-postgres-source}"
DB="${PG_DB:-testdb}"
U="${PG_USER:-replicator}"
REDIS_URL="${REDIS_URL:-redis://:dev-redis-password@localhost:6380/0}"

fail() { printf '  %s\n' "$*" >&2; exit 1; }

[ -f "$SRC/src/dbwatch/models.py" ] || fail "no dbwatch checkout at $SRC (set DBWATCH_SRC)"
docker exec "$C" true 2>/dev/null || fail "postgres container '$C' is not running"

PY=""
for v in python3.13 python3.12 python3.11 python3.10; do
  command -v "$v" >/dev/null && { PY="$v"; break; }
done
[ -n "$PY" ] || fail "need python3.10 or newer; the platform's models use 'str | None'"

WORK="$(mktemp -d)"
SLOT="quell_probe_$$"
psql() { docker exec -i -e PGOPTIONS='-c client_min_messages=warning' "$C" psql -U "$U" -d "$DB" -v ON_ERROR_STOP=1 -q "$@"; }
cleanup() {
  psql -t -A -c "SELECT pg_drop_replication_slot('$SLOT') FROM pg_replication_slots WHERE slot_name='$SLOT'" >/dev/null 2>&1
  psql -c "DROP SCHEMA IF EXISTS probe CASCADE" >/dev/null 2>&1
  rm -rf "$WORK"
}
trap cleanup EXIT

echo "dbwatch at $(cd "$SRC" && git log -1 --format='%h %ad' --date=short 2>/dev/null || echo 'unknown commit')"
echo

# --- 12.5.1  what the text parser keeps --------------------------------------

echo "12.5.1  the connector's regex over real test_decoding output"

psql -t -A -c "SELECT pg_create_logical_replication_slot('$SLOT','test_decoding')" >/dev/null || fail "cannot create a slot (wal_level=logical?)"
psql -c "DROP SCHEMA IF EXISTS probe CASCADE; CREATE SCHEMA probe;
CREATE TABLE probe.t(id int primary key, name varchar(50), amount double precision, seen timestamp);
INSERT INTO probe.t VALUES (1,'ann',2.5,'2026-08-21 10:00:00');
INSERT INTO probe.t VALUES (2,NULL,1.0,now());
UPDATE probe.t SET name='bea' WHERE id=1;
DELETE FROM probe.t WHERE id=1;" >/dev/null 2>&1 || fail "could not build the probe schema"
psql -t -A -c "SELECT data FROM pg_logical_slot_get_changes('$SLOT',NULL,NULL)" > "$WORK/td.txt"

# The connector's own patterns, quoted from connectors/postgres.py rather than
# imported: importing would need its whole dependency tree, and the point is to
# run the pattern the file contains against output the server actually produced.
"$PY" - "$WORK/td.txt" <<'PY'
import re, sys
LINE  = r"table\s+(\S+):\s+(\w+):\s*(.*)"          # postgres.py:_parse_test_decoding
FIELD = r"(\w+)\[\w+\]:('(?:[^']|'')*'|\S+)"       # postgres.py, as written
FIXED = r"(\w+)\[[^\]]+\]:('(?:[^']|'')*'|\S+)"    # one character class changed

lines = [l.strip() for l in open(sys.argv[1]) if l.strip()]
insert = next(l for l in lines if ": INSERT:" in l and "character varying" in l)
fields = re.match(LINE, insert).group(3)
declared = len(re.findall(r"(\w+)\[", fields))

for label, pat in (("as written", FIELD), ("one-char fix", FIXED)):
    row = {m.group(1): m.group(2).strip("'") for m in re.finditer(pat, fields)}
    print(f"    {label:<13} keeps {len(row)}/{declared} columns  {row}")

null_line = next(l for l in lines if ": INSERT:" in l and "]:null" in l)
got = {m.group(1): m.group(2).strip("'") for m in re.finditer(FIXED, re.match(LINE, null_line).group(3))}
print(f"    SQL NULL arrives as {got.get('name')!r} -- indistinguishable from the text 'null'")

upd = next(l for l in lines if ": UPDATE:" in l)
print(f"    UPDATE carries no before-image (REPLICA IDENTITY DEFAULT, issue #106):")
print(f"      {upd[:96]}")
PY

"$PY" -m venv "$WORK/venv" >/dev/null 2>&1 || fail "could not create a venv"
"$WORK/venv/bin/pip" install -q pydantic 'redis>=5' structlog >/dev/null 2>&1 \
  || fail "could not install pydantic/redis/structlog"

# --- 12.5.2  can the platform actually parse what Quell publishes? -----------
#
# THE CHECK THIS SCRIPT MOST NEEDED. The design doc claimed Quell's extended
# events were safe on a bus the platform reads, on the strength of a model that
# ignores unknown fields. The premise was true and the conclusion was false: the
# platform's Actor.username is a plain string with a default rather than an
# optional, and Quell's actor is unobserved -- so a null went out and 0 of 35953
# real events parsed. Verifying a premise is not verifying a conclusion, so this
# runs REAL ENCODED EVENTS through the platform's own model.

echo
echo "12.5.2  the platform parsing Quell's own events"

if ! QUELL_BUS_EVENT_DUMP="$WORK/events.ndjson" \
     go test ./internal/bus/ -run TestDumpBusEventsForProbe -count=1 >/dev/null 2>&1; then
  fail "could not produce events from internal/bus"
fi

DBWATCH_SRC="$SRC" "$WORK/venv/bin/python" - "$WORK/events.ndjson" <<'PYPARSE'
import sys, os, json, collections
sys.path.insert(0, os.path.join(os.environ["DBWATCH_SRC"], "src"))
from dbwatch.models import DBWatchEvent

ok = bad = 0
why = collections.Counter()
dropped = None
for line in open(sys.argv[1]):
    try:
        e = DBWatchEvent.model_validate_json(line)
        ok += 1
        if dropped is None:
            dropped = sorted(set(json.loads(line)) - set(e.model_dump()))
    except Exception as exc:
        bad += 1
        for err in getattr(exc, "errors", lambda: [])()[:1]:
            why[".".join(str(x) for x in err["loc"]) + " " + err["type"]] += 1

if ok + bad == 0:
    sys.exit("    no events to check -- this result would mean nothing")
print(f"    accepted {ok}, rejected {bad}, of {ok + bad} real encoded events")
for reason, n in why.most_common(3):
    print(f"      {reason} x{n}")
if dropped:
    print(f"    additions the platform ignores: {', '.join(dropped)}")
if bad:
    sys.exit("    the platform cannot read what Quell publishes")
PYPARSE
[ $? -eq 0 ] || section_failed

# --- 12.6.2  a dead consumer's entries are not redelivered -------------------

echo
echo "12.6.2  killing a consumer mid-batch, using the platform's own RedisStreamsBus"

DBWATCH_SRC="$SRC" REDIS_URL="$REDIS_URL" "$WORK/venv/bin/python" - <<'PY'
import asyncio, json, os, sys
sys.path.insert(0, os.path.join(os.environ["DBWATCH_SRC"], "src"))
try:
    from dbwatch.bus.redis_streams import RedisStreamsBus
    from dbwatch.models import DBWatchEvent, Operation, DbType
except Exception as exc:
    sys.exit(f"    cannot import the platform's bus: {exc}")
import redis.asyncio as aioredis

URL, DBID = os.environ["REDIS_URL"], "quell-probe"
KEY = f"dbwatch:events:{DBID}"

async def main():
    raw = aioredis.from_url(URL, decode_responses=True)
    try:
        await raw.ping()
    except Exception as exc:
        sys.exit(f"    redis not reachable at {URL}: {exc}")
    await raw.delete(KEY)

    bus = RedisStreamsBus(URL, DBID)
    # The group is created at "$", so it only ever sees entries published after
    # it exists. Creating it first is what the platform does on startup, and it
    # is why a demo must start the consumer before the workload.
    try: await (await bus._get_client()).xgroup_create(KEY, "engine", id="$", mkstream=True)
    except Exception: pass

    for n in (1, 2, 3):
        await bus.publish(DBWatchEvent(source_db_id=DBID, source_db_type=DbType.POSTGRES,
                                       operation=Operation.DELETE, event_id=f"e{n}"))

    seen = []
    agen = bus.consume("engine")
    async for e in agen:                 # die while processing e2: never acks it
        seen.append(e.event_id)
        if e.event_id == "e2":
            break
    await agen.aclose(); await bus.close()

    stranded = []
    for d in await raw.xpending_range(KEY, "engine", min="-", max="+", count=10):
        entry = await raw.xrange(KEY, min=d["message_id"], max=d["message_id"])
        stranded.append(json.loads(entry[0][1]["data"])["event_id"])

    bus2, seen2 = RedisStreamsBus(URL, DBID), []
    async def read():
        async for e in bus2.consume("engine"):
            seen2.append(e.event_id)
    try: await asyncio.wait_for(read(), timeout=4)
    except asyncio.TimeoutError: pass
    await bus2.close()

    print(f"    first consumer saw:  {seen}")
    print(f"    stranded pending:    {stranded}")
    print(f"    restarted saw:       {seen2}")
    never_seen = [e for e in stranded if e not in seen]
    print()
    print(f"    e2 redelivered?      {'YES' if 'e2' in seen2 else 'NO -- lost'}")
    if never_seen:
        print(f"    never delivered at all, and stranded anyway: {never_seen}")
        print(f"    (XREADGROUP count=100 claims a whole batch into the pending list)")
    await raw.delete(KEY); await raw.aclose()

asyncio.run(main())
PY
[ $? -eq 0 ] || section_failed

echo
if [ "$failures" -gt 0 ]; then
  echo "$failures section(s) failed. The numbers above are not a clean run."
  exit 1
fi
echo "all sections completed"

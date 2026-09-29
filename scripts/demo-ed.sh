#!/usr/bin/env bash
# The encryption detector, on its own.
#
#   bash scripts/demo-ed.sh [container] [db] [user]
#
# The full demo shows six beats and ends on this one. This shows only this one,
# because the question it answers -- "what does the detector actually do?" --
# gets lost among five other findings.
#
# The story is one window judged TWICE. Nothing is configured between the two
# verdicts; the second one simply knows what the new values are. That is the
# whole point, and it is why both verdicts are on screen together.
#
# Paced for recording. PACE=0 runs it flat out for a smoke test.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE/.."

C="${1:-postgres-source}"; DB="${2:-testdb}"; U="${3:-replicator}"
PACE="${PACE:-1}"
# The detector is ED's published server (scripts/ed-server.sh), unless
# QUELL_ED_ADDR points at one already running -- which must then be able to
# read this script's scratch directory at the same path.
ED_ADDR="${QUELL_ED_ADDR:-}"
ED_STARTED=""
SLOT="ed_demo_$$"; PUB="ed_demo_pub_$$"
WORK="$(mktemp -d)"

b()    { printf '\n\033[1m%s\033[0m\n' "$*"; }
dim()  { printf '\033[2m%s\033[0m\n' "$*"; }
rule() { printf '\033[2m%s\033[0m\n' "────────────────────────────────────────────────────────────────────────"; }
step() { rule; printf '\n\033[1;36m  %s\033[0m\n\n' "$*"; }
hold() { [ "$PACE" = "0" ] || sleep "$1"; }
psql()  { docker exec -i -e PGOPTIONS='-c client_min_messages=warning' "$C" psql -U "$U" -d "$DB" -v ON_ERROR_STOP=1 -q "$@"; }
psqlt() { psql -tA "$@"; }

cleanup() {
  psqlt -c "SELECT pg_drop_replication_slot('$SLOT') FROM pg_replication_slots WHERE slot_name='$SLOT'" >/dev/null 2>&1
  psql -c "DROP PUBLICATION IF EXISTS $PUB" >/dev/null 2>&1
  psql -c "DROP SCHEMA IF EXISTS ed CASCADE" >/dev/null 2>&1
  [ -n "$ED_STARTED" ] && bash "$HERE/ed-server.sh" stop
  rm -rf "$WORK"
}
trap cleanup EXIT

# --- preconditions, refused loudly rather than half-run ----------------------
command -v docker >/dev/null || { echo "docker not found"; exit 1; }
docker inspect "$C" >/dev/null 2>&1 || { echo "container '$C' is not running"; exit 1; }
[ "$(psqlt -c 'SHOW wal_level' 2>/dev/null)" = "logical" ] || { echo "wal_level must be 'logical'"; exit 1; }
if [ -z "$ED_ADDR" ]; then
  bash "$HERE/ed-server.sh" start "$WORK" 2>"$WORK/ed-server.log" ||
    { echo "the encryption detector could not be started:"; sed 's/^/    /' "$WORK/ed-server.log"; exit 1; }
  ED_STARTED=1; ED_ADDR="127.0.0.1:${QUELL_ED_PORT:-50051}"
fi

go build -o "$WORK/quell" ./cmd/quell || exit 1
go build -o "$WORK/quell-stream" ./cmd/quell-stream || exit 1
go build -o "$WORK/quell-classify" ./cmd/quell-classify || exit 1
go build -o "$WORK/quell-ask-ed" ./cmd/quell-ask-ed || exit 1

port=$(docker port "$C" 5432/tcp 2>/dev/null | head -1 | sed 's/.*://')
pw=$(docker inspect "$C" --format '{{range .Config.Env}}{{println .}}{{end}}' 2>/dev/null |
     sed -n 's/^POSTGRES_PASSWORD=//p' | head -1)
DSN="postgres://$U:${pw:-postgres}@127.0.0.1:$port/$DB?sslmode=disable"

clear
b "  Elastio's encryption detector, in Quell"
dim "  One window, judged twice. Nothing is configured in between."
hold 3

# --- 1 ------------------------------------------------------------------------
step "1 · A customer table, and no ceiling declared for it"
psql <<'SQL' >/dev/null 2>&1
CREATE EXTENSION IF NOT EXISTS pgcrypto;
DROP SCHEMA IF EXISTS ed CASCADE;
CREATE SCHEMA ed;
CREATE TABLE ed.customers (id bigint PRIMARY KEY, name text, contract text);
INSERT INTO ed.customers
SELECT g, (ARRAY['Acme','Globex','Initech','Umbrella'])[1+g%4] || ' Industries Ltd',
       'Net 30. Renews ' || (2026 + g%3) || '-0' || (1+g%9) || '. Account manager on file.'
FROM generate_series(1,4000) g;
SQL
dim "  ed.customers — 4,000 rows"
psql -c "SELECT id, name, left(contract,38) AS contract FROM ed.customers ORDER BY id LIMIT 3"
dim "  Nobody has told Quell how much of this table may be rewritten at once.
  That is the ordinary state of a database, and it is where the rewrite
  detector is blind: a release and an attacker write the same evidence."
hold 6

psql -c "CREATE PUBLICATION $PUB FOR ALL TABLES" >/dev/null 2>&1
psqlt -c "SELECT pg_create_logical_replication_slot('$SLOT','pgoutput')" >/dev/null
dim "  Quell is watching, through PostgreSQL's own replication."
hold 3

# --- 2 ------------------------------------------------------------------------
step "2 · One transaction encrypts every row, in place"
psql -c "UPDATE ed.customers SET name = encode(gen_random_bytes(48),'base64'),
                                 contract = encode(gen_random_bytes(96),'base64')" >/dev/null 2>&1
psql -c "SELECT id, left(name,26) AS name, left(contract,32) AS contract FROM ed.customers ORDER BY id LIMIT 3"
printf '  \033[1;31m%s rows still there — nothing was deleted\033[0m\n' "$(psqlt -c 'SELECT count(*) FROM ed.customers')"
hold 6

"$WORK/quell-stream" -dsn "$DSN" -slot "$SLOT" -publication "$PUB" -source ed \
  -ledger "$WORK/capture.ndjson" -out "$WORK/window.ndjson" -quiet 2>/dev/null
dim "  captured: $(wc -l < "$WORK/window.ndjson" | tr -d ' ') committed transaction(s)"
hold 3

# --- 3 ------------------------------------------------------------------------
step "3 · What Quell can say on its own"
"$WORK/quell" -source ed -sizes-counted < "$WORK/window.ndjson" 2>/dev/null |
  sed -n '/bulk_overwrite/,$p;/UNDECIDABLE/,/^$/p' | head -8
dim "  Correct, and useless. Volume alone cannot separate a migration from an
  attack, so the honest answer is that it cannot judge this."
hold 7

# --- 4 ------------------------------------------------------------------------
step "4 · Hand the values to the encryption detector"
dim "  Quell gathers what the window wrote — one column at a time, decoded,
  and only where there is enough of it to judge."
# Its own summary is printed below, with the temp path left out: a
# scratch directory in shot is noise in a film for someone who does not
# have this machine.
"$WORK/quell-classify" -out "$WORK/blobs" < "$WORK/window.ndjson" 2>/dev/null
hold 3
python3 -c "
import json
for b in json.load(open('$WORK/blobs/manifest.json')):
    print(f\"    {b['relation']}.{b['column']:<12} {b['bytes']:>7,} bytes from {b['rows']:>4} rows\")
"
hold 4
dim "
  Quell does not answer this question. It asks."
"$WORK/quell-ask-ed" -ed "$ED_ADDR" "$WORK/blobs/manifest.json" \
   > "$WORK/verdicts.json" 2>"$WORK/ask-ed.log" || {
  printf '\033[1;31m  the detector could not be reached:\033[0m\n'; sed 's/^/    /' "$WORK/ask-ed.log"; exit 1; }
python3 -c "
import json
for v in json.load(open('$WORK/verdicts.json')):
    mark = '  <== ' if v['classification']=='ENCRYPTED' else '      '
    print(f\"    {v['relation']}.{v['column']:<12} entropy {v['normalised_entropy']:6.2f}%   {v['classification']}{mark}\")
"
hold 7

# --- 5 ------------------------------------------------------------------------
step "5 · The same window, judged again"
"$WORK/quell" -source ed -sizes-counted -encryption "$WORK/verdicts.json" \
  < "$WORK/window.ndjson" 2>/dev/null | sed -n '/FINDING/,/^$/p;/content-analysis/p' | head -10
hold 5
rule
dim "
  The same evidence. Nothing was configured between those two verdicts —
  the second one simply knows what the new values are.

  Quell says what happened to the data.
  The detector says what the data now is.
  Neither of them reaches that sentence alone."
hold 6

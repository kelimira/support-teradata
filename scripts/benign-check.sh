#!/usr/bin/env bash
# Does Quell stay quiet on a real database doing ordinary work?
#
# This is the evidence for the product's central claim, so it is a script rather
# than a number somebody once reported. It drives ten benign jobs against a live
# PostgreSQL -- each one alone and each one with ordinary OLTP committing beside
# it -- runs every capture through the decision stage, and counts findings.
#
# A FINDING ON ANY OF THESE IS A FALSE POSITIVE.
#
# THE POSITIVE CONTROL IS NOT OPTIONAL. Twenty silent captures mean nothing if
# the harness cannot fire at all, so the same path, on the same database, is run
# against a real mass deletion and must produce a finding. A zero without it is
# a statement about a check rather than about the detector.
#
#   usage: benign-check.sh [--reuse <dir>] [container] [db] [user]
#
# --reuse skips the capture phase and grades an existing directory, which is
# what you want while iterating on the rules.
set -uo pipefail

REUSE=""
if [ "${1:-}" = "--reuse" ]; then REUSE="${2:?--reuse needs a directory}"; shift 2; fi

C="${1:-postgres-source}"
DB="${2:-testdb}"
U="${3:-replicator}"

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
WORK="$(mktemp -d)"
DIR="${REUSE:-$WORK/captures}"
SLOT="quell_bc_$$"

cd "$ROOT"

psql() { docker exec -i -e PGOPTIONS='-c client_min_messages=warning' "$C" psql -U "$U" -d "$DB" -v ON_ERROR_STOP=1 -q "$@"; }

cleanup() {
  psql -t -A -c "SELECT pg_drop_replication_slot('$SLOT') FROM pg_replication_slots WHERE slot_name='$SLOT'" >/dev/null 2>&1
  rm -rf "$WORK"
}
trap cleanup EXIT

# PREBUILT, deliberately. `go run` exits 1 whatever the program exited with, so
# it turns a FINDING (2) into an indistinguishable error -- which is how the
# first version of this check could not have told a false positive from a crash.
go build -o "$WORK/quell" ./cmd/quell || exit 1
go build -o "$WORK/quell-capture" ./cmd/tools/quell-capture || exit 1

# --- capture -----------------------------------------------------------------

if [ -z "$REUSE" ]; then
  echo "driving ten benign jobs, each alone and each with live traffic beside it"
  echo
  # workload.sh now fails if any capture lost transactions to the evidence
  # contract, so an incomplete capture cannot reach the grading below.
  QUELL_CAPTURE="$WORK/quell-capture" bash "$HERE/workload.sh" "$C" "$DB" "$U" "$DIR" || {
    echo "capture failed — not grading an incomplete set"
    exit 1
  }
  echo
fi

# --- grade -------------------------------------------------------------------

printf '%-9s %-38s %-6s %s\n' MODE SCENARIO TXNS VERDICT
printf '%s\n' "--------------------------------------------------------------------------"

fp=0; graded=0; undecidable=0

for mode in isolated stream; do
  for tsv in "$DIR/$mode"/*.tsv; do
    [ -e "$tsv" ] || continue
    name=$(basename "$tsv" .tsv)
    nd="$DIR/$mode/$name.ndjson"

    txns=$("$WORK/quell-capture" -out "$nd" < "$tsv" 2>/dev/null |
           awk '/^captured [0-9]+ committed/{print $2}')
    [ -s "$nd" ] || { printf '%-9s %-38s %-6s %s\n' "$mode" "$name" 0 "EMPTY"; continue; }

    # -sizes-counted: workload.sh counts exactly, so this harness may vouch for
    # its denominators. Without it a below-threshold result is reported as
    # undecidable (#103), and this measurement would stop meaning "silent".
    # BEFORE and AFTER. workload.sh has always written the after-sample and
    # nothing read it, so every grade here rested on a denominator with no
    # second opinion. The pair is what catches destruction the stream could not
    # witness -- and what stops a wrong denominator from passing as silence.
    "$WORK/quell" -source "benign-$name" -sizes-counted \
      -sizes "$DIR/$mode/$name.before.json" -sizes-after "$DIR/$mode/$name.after.json" \
      < "$nd" > "$WORK/out" 2>&1
    code=$?
    graded=$((graded + 1))

    case $code in
      0) verdict="silent" ;;
      2) verdict="** FINDING — FALSE POSITIVE **"; fp=$((fp + 1)) ;;
      3) verdict="undecidable"; undecidable=$((undecidable + 1)) ;;
      *) verdict="error($code)"; fp=$((fp + 1)) ;;
    esac
    printf '%-9s %-38s %-6s %s\n' "$mode" "$name" "${txns:-0}" "$verdict"
  done
done

printf '%s\n' "--------------------------------------------------------------------------"

# --- positive control --------------------------------------------------------
#
# Same binaries, same database, same path. If this does not fire, the zero above
# describes a check that cannot fail.

echo
echo "positive control: one transaction removing most of a table"

psql < "$HERE/workload.sql" >/dev/null 2>&1
psql -t -A -c "SELECT pg_create_logical_replication_slot('$SLOT','test_decoding')" >/dev/null

psql -t -A -c "
  SELECT '{' || string_agg(format('%s:%s', to_json('qw.'||table_name), cnt), ',') || '}'
  FROM (
    SELECT table_name,
           (xpath('/row/c/text()',
             query_to_xml(format('SELECT count(*) AS c FROM qw.%I', table_name),
                          false, true, '')))[1]::text::bigint AS cnt
    FROM information_schema.tables WHERE table_schema = 'qw'
  ) t WHERE cnt > 0" > "$WORK/pc.before.json"

rows=$(psql -t -A -c "SELECT count(*) FROM qw.events")
victim=$(( rows * 95 / 100 ))

docker exec -i "$C" psql -U "$U" -d "$DB" -q -v ON_ERROR_STOP=1 -v n="$victim" >/dev/null 2>&1 <<'SQL'
BEGIN;
DELETE FROM qw.events WHERE id IN (SELECT id FROM qw.events ORDER BY id LIMIT :n);
COMMIT;
SQL

bash "$HERE/capture-stream.sh" "$C" "$DB" "$U" "$SLOT" > "$WORK/pc.tsv"
"$WORK/quell-capture" -out "$WORK/pc.ndjson" < "$WORK/pc.tsv" >/dev/null 2>&1
"$WORK/quell" -source positive-control -sizes-counted -sizes "$WORK/pc.before.json" < "$WORK/pc.ndjson" \
  > "$WORK/pc.out" 2>&1
pc=$?

grep -m1 "rows deleted" "$WORK/pc.out" | sed 's/^/  /'
echo "  exit $pc  (0 silent · 2 finding · 3 undecidable)"

# --- verdict -----------------------------------------------------------------

echo
if [ "$graded" -eq 0 ]; then
  echo "NOTHING WAS GRADED — this result is meaningless."
  exit 1
fi

echo "graded $graded captures: $fp false positive(s), $undecidable undecidable"

if [ "$pc" -ne 2 ]; then
  echo
  echo "POSITIVE CONTROL FAILED: a transaction removing $victim of $rows rows did not"
  echo "produce a finding. The count above describes a check that cannot fire, so it"
  echo "is not evidence of anything."
  exit 1
fi
echo "positive control fired, so the count above is a measurement rather than a claim"

[ "$fp" -eq 0 ] || exit 1

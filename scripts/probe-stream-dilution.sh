#!/usr/bin/env bash
# Does a batched job's quantisation signature survive being measured inside a
# real stream, rather than alone on a silent database?
#
# MEASUREMENT INSTRUMENT. Reproduces the three-row table in docs/MVP-DESIGN.md
# section 6.4 ("The measurement above assumes a silent database"). Every corpus
# fixture and probe-batching-shape.sql measures a job in an empty stream; this
# measures the same job with other transactions committing beside it.
#
# The middle run is the control, and it is what makes the finding precise:
# quantisation is computed over destructive transactions only, so dilution by
# inserts and updates must NOT move it. If run 2 differs from run 1, the
# conclusion below does not hold and something else changed.
#
#   usage: probe-stream-dilution.sh <container> <db> <user>
set -euo pipefail

container="${1:?usage: probe-stream-dilution.sh <container> <db> <user>}"
db="${2:?}"
user="${3:?}"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# PGOPTIONS rather than -c: psql ignores stdin when -c is given, which would
# silently skip every heredoc below.
psql() { docker exec -i -e PGOPTIONS='-c client_min_messages=warning' "$container" psql -U "$user" -d "$db" -v ON_ERROR_STOP=1 -q "$@"; }

# $1 = slot, $2 = background SQL to run concurrently with the purge ('' for none)
run_case() {
  local slot="$1" background="$2" label="$3"

  psql <<SQL >/dev/null
SELECT pg_drop_replication_slot('${slot}') FROM pg_replication_slots WHERE slot_name='${slot}';
DROP TABLE IF EXISTS dil_evt, dil_bg;
CREATE TABLE dil_evt(id bigserial PRIMARY KEY, payload text);
CREATE TABLE dil_bg(id bigserial PRIMARY KEY, token text);
INSERT INTO dil_evt(payload) SELECT 'p'||g FROM generate_series(1,2000) g;
INSERT INTO dil_bg(token)   SELECT 't'||g FROM generate_series(1,3000) g;
SELECT pg_create_logical_replication_slot('${slot}','test_decoding');
SQL

  # The job under test: ten transactions of twenty rows, committed per batch.
  psql -c "
DO \$\$ BEGIN
  FOR i IN 1..10 LOOP
    DELETE FROM dil_evt WHERE id IN (SELECT id FROM dil_evt ORDER BY id LIMIT 20);
    COMMIT; PERFORM pg_sleep(0.05);
  END LOOP;
END \$\$;" >/dev/null &
  local purge=$!

  [ -n "$background" ] && psql -c "$background" >/dev/null 2>&1
  wait $purge

  printf '%-38s ' "$label"
  bash "${here}/capture-stream.sh" "$container" "$db" "$user" "$slot" \
    | go run "${here}/../cmd/tools/quell-capture" 2>/dev/null \
    | awk '/modal_size/{ms=$2} /modal_share/{msh=$2} /max_destructive/{md=$2}
           END{printf "modal_size %2s   modal_share %-6s  max_destructive %s\n", ms, msh, md}'

  psql -c "SELECT pg_drop_replication_slot('${slot}')" >/dev/null
}

echo "the same batched purge, measured three ways"
echo

run_case dil_a '' \
  'job alone'

run_case dil_b "
DO \$\$ BEGIN
  FOR i IN 1..200 LOOP
    INSERT INTO dil_bg(token) VALUES ('n'||i); COMMIT;
    UPDATE dil_bg SET token='u' WHERE id=(SELECT id FROM dil_bg ORDER BY id DESC LIMIT 1); COMMIT;
  END LOOP;
END \$\$;" \
  'job + 400 insert/update transactions'

run_case dil_c "
DO \$\$ BEGIN
  FOR i IN 1..200 LOOP
    DELETE FROM dil_bg WHERE id IN (SELECT id FROM dil_bg ORDER BY id LIMIT (1 + (i % 2)));
    COMMIT;
  END LOOP;
END \$\$;" \
  'job + 200 single-row DELETE txns'

cat <<'NOTE'

Run 2 must match run 1: quantisation reads destructive transactions only, so
dilution by inserts and updates cannot move it. Run 3 is the finding — ordinary
concurrent deletes replace the job's modal size with the background's, while
max_destructive survives because a maximum cannot be diluted by smaller values.
NOTE

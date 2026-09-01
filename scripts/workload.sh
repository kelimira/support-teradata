#!/usr/bin/env bash
# Drive realistic benign traffic at a live PostgreSQL and capture it, so the
# benign half of the corpus can be CAPTURED rather than authored.
#
# MEASUREMENT INSTRUMENT, NOT A BENCHMARK. See docs/MVP-DESIGN.md 8.2.1 for why
# this exists and 8.2.2 for what a capture can and cannot establish.
#
# Every job is captured TWICE:
#
#   isolated/  the job alone on a quiet database -- what every corpus fixture is
#   stream/    the same job with ordinary OLTP committing beside it
#
# Both are kept because they demonstrably differ. Measured (issue #47): a batched
# purge reports modal_share 1.000 alone and 0.476 with two hundred ordinary
# single-row deletes running alongside, because the mode stops describing the job
# and starts describing the background. A corpus built only from the first is a
# corpus of jobs nobody will ever observe in isolation.
#
#   usage: workload.sh <container> <db> <user> [outdir]
set -euo pipefail

container="${1:?usage: workload.sh <container> <db> <user> [outdir]}"
db="${2:?}"
user="${3:?}"
outdir="${4:-./captured}"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# PGOPTIONS rather than -c: psql ignores stdin when -c is given, which silently
# skips heredocs.
psql() { docker exec -i -e PGOPTIONS='-c client_min_messages=warning' "$container" psql -U "$user" -d "$db" -v ON_ERROR_STOP=1 -q "$@"; }

# The ten benign jobs, one per corpus scenario. Each is a top-level DO block so
# that COMMIT inside the loop is legal -- wrapped in a FUNCTION it would be one
# transaction of every row, which is a different scenario entirely (ben-08).
job_sql() {
  case "$1" in
  ben-06-purge-monotonic-key)
    echo "DO \$\$ BEGIN
      FOR i IN 1..12 LOOP
        DELETE FROM qw.events WHERE id IN (SELECT id FROM qw.events ORDER BY id LIMIT 100);
        COMMIT; PERFORM pg_sleep(0.02);
      END LOOP; END \$\$;" ;;
  ben-07-purge-uuid-key)
    echo "DO \$\$ BEGIN
      FOR i IN 1..8 LOOP
        DELETE FROM qw.sessions WHERE id IN (SELECT id FROM qw.sessions ORDER BY expires LIMIT 100);
        COMMIT; PERFORM pg_sleep(0.02);
      END LOOP; END \$\$;" ;;
  ben-08-purge-unbatched)
    # One transaction of every row: the PL/pgSQL trap made explicit.
    echo "DELETE FROM qw.events WHERE id IN (SELECT id FROM qw.events ORDER BY id LIMIT 1200);" ;;
  ben-09-soft-delete-sweep)
    echo "DELETE FROM qw.customers WHERE deleted_at IS NOT NULL;" ;;
  ben-10-gdpr-erasure)
    # Real FK cascade: the DATABASE decides the emission order, not this script.
    echo "DO \$\$ BEGIN
      FOR i IN 1..6 LOOP
        DELETE FROM qw.accounts WHERE id = i;
        COMMIT;
      END LOOP; END \$\$;" ;;
  ben-11-etl-reload-same-transaction)
    echo "BEGIN;
      TRUNCATE qw.dim_product;
      INSERT INTO qw.dim_product (id, name) SELECT g, 'prod-' || g FROM generate_series(1, 2000) g;
      COMMIT;" ;;
  ben-12-etl-reload-later-transaction)
    # The COMMIT between the two statements is the entire point of this scenario,
    # and a DO block is how it is expressed. psql -c wraps several statements in
    # ONE implicit transaction, which silently made this identical to ben-11 --
    # measured: both reported 1 transaction, so the pair distinguished nothing.
    echo "DO \$\$ BEGIN
      TRUNCATE qw.dim_product; COMMIT;
      INSERT INTO qw.dim_product (id, name) SELECT g, 'prod-' || g FROM generate_series(1, 2000) g;
      COMMIT;
    END \$\$;" ;;
  ben-13-migration-backfill)
    echo "DO \$\$ BEGIN
      FOR i IN 1..6 LOOP
        UPDATE qw.invoice_lines SET detail = detail || '-v2'
          WHERE id BETWEEN (i-1)*500 + 1 AND i*500;
        COMMIT;
      END LOOP; END \$\$;" ;;
  ben-14-test-data-reseed)
    echo "BEGIN;
      DELETE FROM qw.cart_items;
      INSERT INTO qw.cart_items (cart_id, sku, qty)
        SELECT g / 5, 'sku-' || (g % 400), 1 + (g % 4) FROM generate_series(1, 6000) g;
      COMMIT;" ;;
  ben-05n-ransom-text-in-tickets)
    # Inserts only. The roadmap's content-matching signal, with nothing destroyed:
    # a scenario that must NOT produce a deletion finding.
    echo "INSERT INTO qw.audit_log (note)
      SELECT 'YOUR FILES HAVE BEEN ENCRYPTED contact recovery for the key ' || g
      FROM generate_series(1, 40) g;" ;;
  *) echo "SELECT 1;" ;;
  esac
}

JOBS="ben-06-purge-monotonic-key ben-07-purge-uuid-key ben-08-purge-unbatched
      ben-09-soft-delete-sweep ben-10-gdpr-erasure ben-11-etl-reload-same-transaction
      ben-12-etl-reload-later-transaction ben-13-migration-backfill
      ben-14-test-data-reseed ben-05n-ransom-text-in-tickets"

# Ordinary application traffic: inserts, updates, and the small scattered deletes
# every application performs continuously. The deletes are the part that matters
# -- quantisation is computed over destructive transactions only, so a background
# of pure inserts and updates leaves the signal untouched (measured, #47).
background_sql() {
  echo "DO \$\$ BEGIN
    FOR i IN 1..120 LOOP
      INSERT INTO qw.events (payload) VALUES ('live-' || i); COMMIT;
      UPDATE qw.invoices SET total = total + 1 WHERE id = 1 + (i % 4000); COMMIT;
      DELETE FROM qw.sessions WHERE id IN (SELECT id FROM qw.sessions ORDER BY expires LIMIT (1 + (i % 2)));
      COMMIT;
    END LOOP; END \$\$;"
}

slot_drop() { psql -c "SELECT pg_drop_replication_slot('$1') FROM pg_replication_slots WHERE slot_name='$1'" >/dev/null; }

# Sample every table's row count into the JSON object cmd/quell reads.
#
# EXACT COUNTS, not n_live_tup, and the reasoning changed. This used to argue
# that an exact count is a full scan and proportion only needs a few percent --
# true of a production sampler, and irrelevant here. THIS IS A TEST HARNESS
# MEASURING THE DETECTOR, on a fixture-sized schema, and its denominator has to
# be beyond question or every verdict it grades inherits the doubt.
#
# The estimate is not trustworthy at this scale. Measured on the demo database:
# n_live_tup read 40,000 for a table holding 18,890, and on a 1,000-row table it
# read 1,000 then 2,000 seconds later while pg_class.reltuples read 1,000
# throughout. A denominator twice the truth halves every proportion, so a wiped
# table lands below the reporting threshold and grades as silence (issue #103).
#
# scripts/demo.sh made this same switch for the same reason. This is the second
# place the estimate was wrong enough to matter.
sample_sizes() {
  psql -tAc "
    SELECT '{' || string_agg(format('%s:%s', to_json('qw.'||table_name), cnt), ',') || '}'
    FROM (
      SELECT table_name,
             (xpath('/row/c/text()',
               query_to_xml(format('SELECT count(*) AS c FROM qw.%I', table_name),
                            false, true, '')))[1]::text::bigint AS cnt
      FROM information_schema.tables WHERE table_schema = 'qw'
    ) t"
}

capture_job() {
  local job="$1" mode="$2" slot="qw_$$"
  slot_drop "$slot"
  psql -c "SELECT pg_create_logical_replication_slot('$slot','test_decoding')" >/dev/null

  # Sizes BEFORE the job. Without a denominator sampled on the same database at
  # the same moment, proportion -- the design's primary signal -- is not
  # computable at all: measured across twenty captures, it resolved on none of
  # them.
  sample_sizes > "${outdir}/${mode}/${job}.before.json"

  if [ "$mode" = stream ]; then
    psql -c "$(background_sql)" >/dev/null 2>&1 &
    local bg=$!
    psql -c "$(job_sql "$job")" >/dev/null 2>&1 || true
    wait $bg 2>/dev/null || true
  else
    psql -c "$(job_sql "$job")" >/dev/null 2>&1 || true
  fi

  sample_sizes > "${outdir}/${mode}/${job}.after.json"

  bash "${here}/capture-stream.sh" "$container" "$db" "$user" "$slot" > "${outdir}/${mode}/${job}.tsv"
  slot_drop "$slot"

  # Read BOTH numbers quell-capture reports, and stderr.
  #
  # This used to awk out the transaction count and discard the rest, including
  # `M rejected by the contract`. That is how a TOTAL break went unnoticed: a
  # change to key inference made every UPDATE on an updates-only relation fail
  # validation, 120 transactions per capture were dropped, and this line printed
  # a healthy-looking count regardless. A capture that silently loses evidence is
  # worse than one that fails, because the measurement taken from it still looks
  # like a measurement.
  local out txns rejected
  out=$("${QUELL_CAPTURE:-go run ${here}/../cmd/tools/quell-capture}" \
        < "${outdir}/${mode}/${job}.tsv" 2>&1)
  # Anchored to the SUMMARY line. `/^captured/` also matches every rejection
  # line -- they read "captured transaction N does not satisfy the contract" --
  # so with rejections present it printed "transaction" and the count together.
  # The parse broke precisely when the number mattered.
  txns=$(printf '%s' "$out" | awk '/^captured [0-9]+ committed/{print $2}')
  rejected=$(printf '%s' "$out" | sed -n 's/.*, \([0-9][0-9]*\) rejected by the contract.*/\1/p')

  printf '  %-8s %-38s %6s transactions' "$mode" "$job" "${txns:-0}"
  if [ "${rejected:-0}" -gt 0 ] 2>/dev/null; then
    printf '  \033[1;31m%s REJECTED\033[0m\n' "$rejected"
    printf '\n  %s/%s lost %s transaction(s) to the evidence contract.\n' "$mode" "$job" "$rejected"
    printf '  A capture with rejections is not a capture of that traffic, and every\n'
    printf '  figure measured from it would be wrong in a way that looks fine.\n\n'
    printf '%s\n' "$out" | grep -m3 "does not satisfy" || true
    rejections_seen=$((rejections_seen + rejected))
  else
    printf '\n'
  fi
}

rejections_seen=0

mkdir -p "${outdir}/isolated" "${outdir}/stream"

echo "seeding schema qw"
psql < "${here}/workload.sql" >/dev/null
echo

for job in $JOBS; do
  # Reseed between jobs so each starts from the same state; otherwise job N sees
  # whatever job N-1 left behind and the capture is not reproducible.
  psql < "${here}/workload.sql" >/dev/null
  capture_job "$job" isolated
  psql < "${here}/workload.sql" >/dev/null
  capture_job "$job" stream
done

echo
if [ "$rejections_seen" -gt 0 ]; then
  echo "REFUSING TO REPORT SUCCESS: ${rejections_seen} transaction(s) were rejected across"
  echo "these captures. They are incomplete, and anything measured from them is a"
  echo "measurement of what survived rather than of what the database did."
  exit 1
fi

echo "captures written to ${outdir}/{isolated,stream}/"
echo "compare one against the authored corpus:"
echo "  go run ./cmd/tools/quell-capture -against testdata/corpus < ${outdir}/isolated/ben-06-purge-monotonic-key.tsv"

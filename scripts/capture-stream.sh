#!/usr/bin/env bash
# Drain a logical replication slot into the tab-separated form internal/capture reads.
#
# MEASUREMENT INSTRUMENT, NOT THE CONNECTOR. The production capture path is
# pgoutput and belongs to M3; this uses the textual test_decoding plugin because
# it buys a real measurement today at the cost of a tool we intend to delete.
#
# include-timestamp is not optional: commit time governs ordering and windows,
# and a capture without it is not usable evidence.
set -euo pipefail

container="${1:?usage: capture-stream.sh <container> <db> <user> <slot>}"
db="${2:?}"
user="${3:?}"
slot="${4:?}"

docker exec -i "$container" psql -U "$user" -d "$db" -t -A -F$'\t' -c \
  "SELECT lsn, xid, data FROM pg_logical_slot_get_changes('${slot}', NULL, NULL, 'include-timestamp', 'on')"

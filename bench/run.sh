#!/usr/bin/env bash
# Bench rig for the database monitoring agent. See bench/README.md.
#
#   bench/run.sh <idle|oltp|burst> [image]
#
# Starts a PostgreSQL with logical replication, the protocol stub, and the
# agent IMAGE under Fargate's floor (0.25 vCPU, 512 MiB, linux/arm64), runs
# one scenario, and writes the measurements to $OUT (default
# bench/out/<scenario>-<image tag>-<time>). Every container it starts is
# removed on exit.
set -euo pipefail

SCENARIO=${1:?usage: bench/run.sh <idle|oltp|burst> [image]}
IMAGE=${2:-elastio-dbmon-agent:bench}
DURATION=${DURATION:-300}            # seconds, idle and oltp
TPS=${TPS:-200}                      # oltp rate
BURST_DELETE=${BURST_DELETE:-1000000}
BURST_INSERT=${BURST_INSERT:-500000}
ENV_PREFIX=${ENV_PREFIX:-ELASTIO_DBMON}   # QUELL for agents before 0.1.5
CPUS=${CPUS:-0.25}
MEMORY=${MEMORY:-512m}
PLATFORM=${PLATFORM:-linux/arm64}
STUB_PORT=${STUB_PORT:-18080}
PG_PORT=${PG_PORT:-55433}            # host port for psql from outside; the rig itself uses docker exec
EXTRA_ENV=${EXTRA_ENV:-}              # e.g. "GOGC=50 GOMEMLIMIT=400MiB"
PPROF=${PPROF:-0}                     # 1: the image is built with GOTAGS=dbmon_pprof; collect profiles

ROOT=$(cd "$(dirname "$0")/.." && pwd)
TAG=${IMAGE##*:}
OUT=${OUT:-$ROOT/bench/out/$SCENARIO-$TAG-$(date +%Y%m%dT%H%M%S)}
mkdir -p "$OUT"
NET=dbmon-bench
PG=dbmon-bench-pg
AGENT=dbmon-bench-agent
PROBE=dbmon-bench-probe
STUB_PID=
COLLECT_PIDS=()

log() { printf '%s %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$OUT/run.log" >&2; }

cleanup() {
  set +e
  [ -n "$STUB_PID" ] && kill "$STUB_PID" 2>/dev/null
  for p in "${COLLECT_PIDS[@]}"; do kill "$p" 2>/dev/null; done
  docker logs "$AGENT" >"$OUT/agent.log" 2>&1
  docker inspect "$AGENT" --format '{{json .State}}' >"$OUT/agent-state.json" 2>/dev/null
  docker logs "$PROBE" >"$OUT/probe.log" 2>&1
  docker rm -f "$PROBE" "$AGENT" "$PG" >/dev/null 2>&1
  docker network rm "$NET" >/dev/null 2>&1
}
trap cleanup EXIT

psql_() { docker exec -i "$PG" psql -v ON_ERROR_STOP=1 -qAt -U postgres -d bench "$@"; }

docker rm -f "$PROBE" "$AGENT" "$PG" >/dev/null 2>&1 || true
docker network create "$NET" >/dev/null 2>&1 || true

log "postgres"
# The command the rig is specified with, on a network the agent can reach, and
# logging every statement the agent's own role runs, so its load on the
# customer's database can be counted.
docker run -d --rm --name "$PG" --network "$NET" -e POSTGRES_PASSWORD=bench -e POSTGRES_DB=bench \
  -p "$PG_PORT":5432 postgres:16-alpine \
  -c wal_level=logical -c max_replication_slots=10 -c max_wal_senders=10 \
  -c log_line_prefix='%m [%u] ' >/dev/null
for _ in $(seq 60); do
  docker exec "$PG" pg_isready -U postgres -d bench >/dev/null 2>&1 && psql_ -c 'select 1' >/dev/null 2>&1 && break
  sleep 1
done

psql_ <<SQL
CREATE TABLE bench_oltp (id bigint PRIMARY KEY, account int NOT NULL, amount numeric NOT NULL, note text, updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE bench_oltp_log (id bigserial PRIMARY KEY, account int NOT NULL, amount numeric NOT NULL, at timestamptz NOT NULL DEFAULT now());
CREATE TABLE bench_burst (id bigint PRIMARY KEY, payload text NOT NULL, n int NOT NULL, created_at timestamptz NOT NULL DEFAULT now());
INSERT INTO bench_oltp SELECT g, g % 1000, 100, md5(g::text), now() FROM generate_series(1, 100000) g;
INSERT INTO bench_burst SELECT g, md5(g::text) || md5((g * 7)::text), g % 97, now() FROM generate_series(1, $BURST_DELETE) g;
ANALYZE;
CREATE ROLE dbmon_agent LOGIN REPLICATION PASSWORD 'bench';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO dbmon_agent;
ALTER ROLE dbmon_agent SET log_statement = 'all';
CREATE PUBLICATION dbmon_bench FOR TABLE bench_oltp, bench_oltp_log, bench_burst;
SELECT 1 FROM pg_create_logical_replication_slot('dbmon_bench', 'pgoutput');
SQL

log "stub on :$STUB_PORT"
STUB_BIN=${STUB_BIN:-$OUT/stub}
[ -x "$STUB_BIN" ] || (cd "$ROOT" && go build -o "$STUB_BIN" ./bench/stub)
"$STUB_BIN" -addr ":$STUB_PORT" -token bench-token >"$OUT/stub.jsonl" 2>"$OUT/stub.log" &
STUB_PID=$!
sleep 1

log "agent $IMAGE ($CPUS vCPU, $MEMORY, $PLATFORM)"
envs=(-e "${ENV_PREFIX}_SERVER_URL=http://host.docker.internal:$STUB_PORT"
      -e "${ENV_PREFIX}_API_KEY=bench-token"
      -e "${ENV_PREFIX}_DATABASE_URL=postgres://dbmon_agent:bench@$PG:5432/bench?sslmode=disable"
      -e "${ENV_PREFIX}_SLOT=dbmon_bench" -e "${ENV_PREFIX}_PUBLICATION=dbmon_bench"
      -e "${ENV_PREFIX}_AGENT_NAME=bench"
      -e GODEBUG=gctrace=1)
for kv in $EXTRA_ENV; do envs+=(-e "$kv"); done
ports=()
[ "$PPROF" = 1 ] && ports=(-p 127.0.0.1:6060:6060)
docker run -d --name "$AGENT" --network "$NET" --add-host host.docker.internal:host-gateway "${ports[@]}" \
  --platform "$PLATFORM" --cpus "$CPUS" --memory "$MEMORY" --memory-swap "$MEMORY" \
  "${envs[@]}" "$IMAGE" >/dev/null
docker image inspect "$IMAGE" --format '{{.Size}}' >"$OUT/image-bytes"

# The probe shares the agent's PID namespace and reads /proc/1 once a second:
# resident set, its high-water mark, and CPU ticks (user+system, 100 per s).
docker run -d --name "$PROBE" --pid "container:$AGENT" alpine:3.20 sh -c '
  while :; do
    set -- $(cut -d" " -f14,15 /proc/1/stat 2>/dev/null)
    echo "$(date +%s) $(awk "/^VmRSS|^VmHWM/{printf \"%s \", \$2}" /proc/1/status 2>/dev/null)$(( ${1:-0} + ${2:-0} ))"
    sleep 1
  done' >/dev/null

stats() { curl -s "http://127.0.0.1:$STUB_PORT/_stats"; }
agentlines() { docker logs "$PG" 2>&1 | grep -c '\[dbmon_agent\]' || true; }

log "warm-up: waiting for the stream"
for _ in $(seq 120); do
  docker logs "$AGENT" 2>&1 | grep -q 'registered as' && break
  sleep 1
done
sleep 30

mark() { echo "$1 $(date +%s)" >>"$OUT/marks"; }

if [ "$PPROF" = 1 ]; then
  # Profiles for the whole scenario: runtime.MemStats every 5 s, consecutive
  # 30 s CPU profiles, and a heap profile every 10 s. Merge the CPU profiles
  # with `go tool pprof -proto cpu-*.pprof > cpu.pprof`.
  mkdir -p "$OUT/pprof"
  ( while :; do printf '{"t":%s,"vars":%s}\n' "$(date +%s)" "$(curl -s localhost:6060/debug/vars | tr -d '\n')"; sleep 5; done ) >>"$OUT/pprof/vars.jsonl" 2>/dev/null &
  COLLECT_PIDS+=($!)
  ( while :; do curl -s -o "$OUT/pprof/cpu-$(date +%s).pprof" "localhost:6060/debug/pprof/profile?seconds=30" || sleep 5; done ) &
  COLLECT_PIDS+=($!)
  ( while :; do curl -s -o "$OUT/pprof/heap-$(date +%s).pprof" "localhost:6060/debug/pprof/heap"; sleep 10; done ) &
  COLLECT_PIDS+=($!)
fi
stats >"$OUT/stats-start.json"; echo "$(agentlines)" >"$OUT/pg-lines-start"
mark start

case "$SCENARIO" in
idle)
  log "idle for ${DURATION}s"
  sleep "$DURATION"
  ;;
oltp)
  cat >"$OUT/oltp.sql" <<'PGB'
\set aid random(1, 100000)
BEGIN;
UPDATE bench_oltp SET amount = amount + 1, updated_at = now() WHERE id = :aid;
INSERT INTO bench_oltp_log (account, amount) VALUES (:aid, 1);
END;
PGB
  docker cp "$OUT/oltp.sql" "$PG:/tmp/oltp.sql"
  log "oltp at ${TPS} txn/s for ${DURATION}s"
  docker exec "$PG" pgbench -n -U postgres -c 4 -j 2 -R "$TPS" -T "$DURATION" -f /tmp/oltp.sql bench >"$OUT/pgbench.log" 2>&1
  mark load-end
  log "waiting for the last window (idle close is 60s)"
  sleep 90
  ;;
burst)
  wait_window() { # $2: how many windows the stub must have accepted
    for _ in $(seq 1200); do
      if ! docker inspect "$AGENT" --format '{{.State.Running}}' | grep -q true; then
        log "the agent is not running: $(docker inspect "$AGENT" --format 'oom={{.State.OOMKilled}} exit={{.State.ExitCode}}')"
        return 1
      fi
      if python3 - "$OUT/stub.jsonl" "$2" <<'PY'
import json,sys
n=0
for l in open(sys.argv[1]):
    try: n+=json.loads(l).get("event")=="window"
    except Exception: pass
sys.exit(0 if n>=int(sys.argv[2]) else 1)
PY
      then return 0; fi
      sleep 1
    done
    return 1
  }
  w0=$(grep -c '"window"' "$OUT/stub.jsonl" || true)
  echo $((BURST_DELETE + BURST_INSERT)) >"$OUT/rows"
  log "one DELETE of $BURST_DELETE rows"
  mark delete-begin
  psql_ -c "DELETE FROM bench_burst" >/dev/null
  mark delete-commit
  if wait_window x $((w0 + 1)); then mark delete-judged; else mark delete-failed; fi
  if ! grep -q delete-failed "$OUT/marks"; then
    log "one INSERT of $BURST_INSERT rows"
    mark insert-begin
    psql_ -c "INSERT INTO bench_burst SELECT g, md5(g::text) || md5((g * 7)::text), g % 97, now() FROM generate_series(1, $BURST_INSERT) g" >/dev/null
    mark insert-commit
    if wait_window x $((w0 + 2)); then mark insert-judged; else mark insert-failed; fi
    sleep 20
  fi
  ;;
*) echo "unknown scenario $SCENARIO" >&2; exit 2 ;;
esac

mark end
stats >"$OUT/stats-end.json"; echo "$(agentlines)" >"$OUT/pg-lines-end"
docker logs "$PG" >"$OUT/pg.log" 2>&1
cleanup; trap - EXIT
python3 "${SUMMARIZE:-$ROOT/bench/summarize.py}" "$OUT" | tee "$OUT/summary.txt"

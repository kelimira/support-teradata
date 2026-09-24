# Bench rig

Measures the agent where it runs: one container at the Fargate floor (0.25
vCPU, 512 MiB, linux/arm64) reading a real PostgreSQL's logical replication
and reporting to a stub of the server. Numbers for a release are quoted from
this rig, run before and after a change.

## What it needs

Docker, Go, Python 3, curl. On an arm64 host (Apple silicon, Graviton) the
image runs natively; elsewhere set `PLATFORM=linux/amd64` rather than
measure under emulation.

## Running it

```sh
docker build -t elastio-dbmon-agent:bench .
bench/run.sh idle  elastio-dbmon-agent:bench   # DURATION=300 by default
bench/run.sh oltp  elastio-dbmon-agent:bench   # TPS=200 small transactions
bench/run.sh burst elastio-dbmon-agent:bench   # one DELETE, then one INSERT
```

Each run starts a fresh `postgres:16-alpine` with `wal_level=logical`, a
publication and a slot, the stub (`bench/stub`) on port 18080, and the agent;
runs one scenario; removes every container it started; and writes to
`bench/out/<scenario>-<tag>-<time>/`:

| File | What |
| --- | --- |
| `summary.txt` | the numbers below, as JSON |
| `probe.log` | once a second: time, VmHWM kB, VmRSS kB, CPU ticks of the agent's PID 1 |
| `agent.log` | the agent's log, with `GODEBUG=gctrace=1` |
| `stub.jsonl` | every judged window the stub accepted, and how long after its last commit |
| `pg.log` | PostgreSQL's log; the agent's role logs every statement it runs |
| `pprof/` | with `PPROF=1`: MemStats every 5 s, CPU profiles, heap profiles |

`summary.txt` reports peak RSS (VmHWM, the kernel's high-water mark), steady
RSS (the median over the last minute), CPU as a share of one core and of the
0.25 vCPU task, GC cycles and peak GC heap, whether the agent was OOM-killed,
the windows judged and, for a burst, seconds from commit to judged window,
the agent's requests per minute to the server and statements per minute on
the database, and with `PPROF=1` allocations per transaction (oltp) or row
(burst).

Knobs, as environment variables: `DURATION`, `TPS`, `BURST_DELETE`,
`BURST_INSERT`, `CPUS`, `MEMORY`, `PLATFORM`, `EXTRA_ENV` (e.g.
`"GOGC=50"`), `ENV_PREFIX=QUELL` for an agent older than 0.1.5, and
`PPROF=1` for an image built with `--build-arg GOTAGS=dbmon_pprof`, which
serves `net/http/pprof` and expvar on :6060. A release image is built
without that tag and contains none of it.

A burst window closes only when the database has been quiet for a minute, so
commit-to-judged is at least 60 s by policy; what the rig measures is the
time beyond that.

## The same path without Docker

`go run ./bench/burst -delete 1000000 -insert 500000` pushes pgoutput wire
messages for the same two transactions through the agent's own packages
(source, minimiser, pipeline, file ledger, windower, judge) against an
in-memory server, and prints the peak heap, peak live heap and allocations
per row. `-cpuprofile` and `-heapprofile` write profiles. It is for iterating
on that path in seconds; quote the container rig.

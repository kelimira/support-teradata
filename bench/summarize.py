#!/usr/bin/env python3
"""Summarise one bench/run.sh output directory. See bench/README.md."""
import json, os, re, statistics, sys

out = sys.argv[1]
cpus = float(os.environ.get("CPUS", "0.25"))

def read(name, default=""):
    try:
        with open(os.path.join(out, name)) as f:
            return f.read()
    except FileNotFoundError:
        return default

marks = {}
for line in read("marks").splitlines():
    k, v = line.split()
    marks[k] = int(v)
start, end = marks.get("start"), marks.get("end") or max(marks.values())

samples = []  # (t, hwm_kb, rss_kb, ticks)
for line in read("probe.log").splitlines():
    p = line.split()
    if len(p) == 4:
        samples.append(tuple(int(x) for x in p))
during = [s for s in samples if start <= s[0] <= end]
res = {"scenario": os.path.basename(out)}
if during:
    elapsed = during[-1][0] - during[0][0]
    ticks = during[-1][3] - during[0][3]
    res["elapsed_s"] = elapsed
    res["peak_rss_mib"] = round(max(s[1] for s in samples) / 1024, 1)  # VmHWM, whole run
    tail = [s[2] for s in during if s[0] >= during[-1][0] - 60]
    res["steady_rss_mib"] = round(statistics.median(tail) / 1024, 1)
    res["cpu_seconds"] = ticks / 100
    if elapsed:
        res["cpu_pct_of_one_core"] = round(100 * ticks / 100 / elapsed, 2)
        res["cpu_pct_of_task"] = round(100 * ticks / 100 / elapsed / cpus, 2)

heaps = [int(m.group(1)) for m in re.finditer(r"gc \d+ @[\d.]+s [\d%]+: .*? (\d+)->\d+->\d+ MB", read("agent.log"))]
if heaps:
    res["peak_gc_heap_mib"] = max(heaps)
    res["gc_cycles"] = len(heaps)

try:
    state = json.loads(read("agent-state.json", "{}"))
    res["oom_killed"] = state.get("OOMKilled")
    res["running_at_end"] = state.get("Running")
except json.JSONDecodeError:
    pass

windows = []
for line in read("stub.jsonl").splitlines():
    try:
        e = json.loads(line)
    except json.JSONDecodeError:
        continue
    if e.get("event") == "window":
        windows.append(e)
res["windows"] = len(windows)
for phase in ("delete", "insert"):
    if f"{phase}-commit" in marks and f"{phase}-judged" in marks:
        res[f"{phase}_commit_to_judged_s"] = marks[f"{phase}-judged"] - marks[f"{phase}-commit"]
    if f"{phase}-failed" in marks:
        res[f"{phase}_judged"] = "NEVER (agent died or timed out)"
res["judged"] = [{"to": w["to"], "transactions": w["transactions"], "bytes": w["bytes"],
                  "findings": w.get("findings"),
                  "rows": {r["relation"]: {k: r.get(k, 0) for k in ("inserted", "updated", "deleted")}
                           for r in (w.get("relations") or []) if r.get("inserted") or r.get("updated") or r.get("deleted")},
                  **({"oversized": {"recommended_task_memory_mib": w["oversized"]["recommended_task_memory_mib"],
                                    "budget_mib": round(w["oversized"]["budget_bytes"] / 2**20, 1),
                                    "memory_limit_mib": round(w["oversized"]["memory_limit_bytes"] / 2**20, 1),
                                    "held_mib": [round(t["held_bytes"] / 2**20, 1) for t in w["oversized"]["transactions"]]}}
                     if w.get("oversized") else {})}
                 for w in windows if w.get("transactions", 0) and (w.get("oversized") or w.get("bytes", 0) > 1 << 20)]
# What the agent found it was given, from its first log line.
for line in read("agent.log").splitlines():
    if '"msg":"starting"' in line:
        try:
            sl = json.loads(line)
            res["limits"] = {k: sl.get(k) for k in ("memory_limit_bytes", "memory_limit_from", "go_memory_limit_bytes",
                                                     "go_memory_limit_from", "gomaxprocs", "gomaxprocs_from")}
        except json.JSONDecodeError:
            pass
        break
big = [w for w in windows if w.get("bytes", 0) > 1 << 20]
if big:
    res["big_windows"] = [{k: w[k] for k in ("transactions", "bytes", "closed_by", "seconds_after_last_commit", "findings")} for w in big]

try:
    s0, s1 = json.loads(read("stats-start.json")), json.loads(read("stats-end.json"))
    mins = (end - start) / 60
    res["server_requests_per_min"] = {k: round((v - s0["requests"].get(k, 0)) / mins, 2)
                                      for k, v in sorted(s1["requests"].items()) if v - s0["requests"].get(k, 0)}
    sent = sum(s1["body_bytes"].values()) - sum(s0["body_bytes"].values())
    res["server_bytes_per_min"] = round(sent / mins)
    l0, l1 = int(read("pg-lines-start", "0") or 0), int(read("pg-lines-end", "0") or 0)
    res["agent_statements_on_db_per_min"] = round((l1 - l0) / mins, 2)
except (json.JSONDecodeError, KeyError, ValueError, ZeroDivisionError):
    pass

pgb = read("pgbench.log")
m = re.search(r"tps = ([\d.]+)", pgb)
if m:
    res["pgbench_tps"] = float(m.group(1))
    m2 = re.search(r"number of transactions actually processed: (\d+)", pgb)
    if m2:
        res["transactions"] = int(m2.group(1))
vars_ = []
for line in read("pprof/vars.jsonl").splitlines():
    try:
        v = json.loads(line)
        vars_.append((v["t"], v["vars"]["memstats"]))
    except (json.JSONDecodeError, KeyError, TypeError):
        pass
vd = [v for v in vars_ if start <= v[0] <= end]
if len(vd) >= 2:
    mallocs = vd[-1][1]["Mallocs"] - vd[0][1]["Mallocs"]
    total = vd[-1][1]["TotalAlloc"] - vd[0][1]["TotalAlloc"]
    res["peak_heap_inuse_mib"] = round(max(v[1]["HeapInuse"] for v in vars_) / 2**20, 1)
    res["allocs"] = mallocs
    res["alloc_mib"] = round(total / 2**20, 1)
    work = res.get("transactions") or int(read("rows", "0").strip() or 0)
    if work:
        unit = "txn" if res.get("transactions") else "row"
        res[f"allocs_per_{unit}"] = round(mallocs / work, 1)
        res[f"alloc_bytes_per_{unit}"] = round(total / work)

try:
    res["image_mib"] = round(int(read("image-bytes").strip()) / 2**20, 1)
except ValueError:
    pass

json.dump(res, sys.stdout, indent=2)
print()

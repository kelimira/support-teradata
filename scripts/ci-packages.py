#!/usr/bin/env python3
"""Partition every Go package exactly once, including newly added packages."""
import subprocess
import sys

LANES = ("core", "bus", "replication", "runtime")

def lane(package, module):
    path = package.removeprefix(module + "/")
    if path == "internal/bus":
        return "bus"
    if path in ("internal/replication", "internal/retention"):
        return "replication"
    if path in ("internal/agent", "internal/serverdb", "cmd/quell", "cmd/quell-stream"):
        return "runtime"
    return "core"

module = subprocess.check_output(["go", "list", "-m"], text=True).strip()
packages = subprocess.check_output(["go", "list", "./..."], text=True).splitlines()
if not packages:
    raise SystemExit("No Go packages were found")
groups = {name: [p for p in packages if lane(p, module) == name] for name in LANES}
assert sorted(p for group in groups.values() for p in group) == sorted(packages)
assert all(groups.values()), "A test lane is empty"
if sys.argv[1] == "--check":
    print(f"{len(packages)} packages covered exactly once across {len(LANES)} lanes")
else:
    print("\n".join(groups[sys.argv[1]]))

#!/usr/bin/env python3
"""Reject omitted/skipped live tests without counting slash-named child cases."""
import re
import sys
from pathlib import Path


def counts(log):
    passed = len(re.findall(r"^--- PASS: TestLive\w* \(", log, re.MULTILINE))
    skipped = len(re.findall(r"^\s*--- SKIP: TestLive", log, re.MULTILINE))
    return passed, skipped


def valid(log, expected):
    passed, skipped = counts(log)
    return passed == expected and skipped == 0


if sys.argv[1] == "--self-test":
    parent = "--- PASS: TestLiveFoo (0.01s)\n"
    child = "    --- PASS: TestLiveFoo/damaged (0.01s)\n"
    assert valid(parent + child, 1)
    assert not valid(child, 1), "Child-only output must fail"
    assert not valid(parent + "    --- SKIP: TestLiveFoo/damaged (0.01s)\n", 1)
    assert not valid(parent + parent, 1), "Duplicate output must fail"
    assert not valid("", 1), "Omitted live tests must fail"
    print("Live-test guard: parent/child, omitted, duplicate and skipped controls passed")
else:
    expected = 0
    for directory in Path(sys.argv[1]).read_text().splitlines():
        for source in Path(directory).glob("*_test.go"):
            expected += len(re.findall(r"^func TestLive\w*\(", source.read_text(), re.MULTILINE))
    log = Path(sys.argv[2]).read_text()
    passed, skipped = counts(log)
    print(f"Live tests: {passed} top-level passes, {skipped} skips, {expected} definitions")
    if not valid(log, expected):
        raise SystemExit("Every defined live test must run and pass; no live subtest may skip")

#!/usr/bin/env python3
"""Verify that relative Markdown links resolve to files that exist.

The documents cross-reference each other heavily and will be reorganised.
A dead link in a design document is small, and it quietly makes the whole
document less trustworthy.

Usage:
    check-links.py              scan the working tree
    check-links.py --self-test  prove the extractor behaves on known input
"""
import re
import sys
from pathlib import Path

LINK = re.compile(r"\[[^\]]*\]\(([^)]+)\)")
SKIP_DIRS = {".git", "node_modules", "vendor", ".venv", "third_party"}


def links_in(text):
    """Yield (line_no, target) for relative links, skipping external and anchors."""
    for line_no, line in enumerate(text.splitlines(), 1):
        for target in LINK.findall(line):
            target = target.split()[0].strip()          # drop any optional title
            if target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            yield line_no, target.split("#", 1)[0]      # drop the anchor fragment


def self_test():
    """Positive control: a relative target is extracted. Negative: externals are not."""
    found = [t for _, t in links_in("see [design](docs/NOT-A-REAL-FILE.md) here")]
    if found != ["docs/NOT-A-REAL-FILE.md"]:
        print(f"SELF-TEST FAILED: expected the relative target, got {found}")
        return 1
    skipped = [t for _, t in links_in("[site](https://example.com) and [top](#top)")]
    if skipped:
        print(f"SELF-TEST FAILED: external or anchor links were not skipped: {skipped}")
        return 1
    print("self-test ok: extracts relative targets, skips external links and anchors")
    return 0


def main(argv):
    if "--self-test" in argv:
        return self_test()

    root = Path(__file__).resolve().parent.parent
    checked = 0
    failures = 0

    for path in sorted(root.rglob("*.md")):
        if any(part in SKIP_DIRS for part in path.relative_to(root).parts):
            continue
        for line_no, target in links_in(path.read_text(encoding="utf-8")):
            if not target:
                continue
            checked += 1
            if not (path.parent / target).resolve().exists():
                print(f"{path.relative_to(root)}:{line_no}: broken link -> {target}")
                failures += 1

    print(f"checked {checked} relative links, {failures} broken")
    if checked == 0:
        print("ERROR: found no relative links - this check proved nothing")
        return 1
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

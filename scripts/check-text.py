#!/usr/bin/env python3
"""Reject hidden and bidirectional characters in tracked text files.

A zero-width space copied out of a PDF once reached a draft of the solution
brief. It is invisible in every editor and in every diff view, so it survives
review by construction. This check exists for that defect class.

Note: forbidden characters are constructed from their code points, never
written literally. A literal here would make this file fail its own check.

Usage:
    check-text.py              scan the working tree
    check-text.py --self-test  prove the detector fires on a known-bad input
"""
import sys
from pathlib import Path

FORBIDDEN = {
    0x200B: "ZERO WIDTH SPACE",
    0x200C: "ZERO WIDTH NON-JOINER",
    0x200D: "ZERO WIDTH JOINER",
    0x2060: "WORD JOINER",
    0xFEFF: "ZERO WIDTH NO-BREAK SPACE (BOM)",
    0x00AD: "SOFT HYPHEN",
}
FORBIDDEN.update({cp: "BIDIRECTIONAL CONTROL" for cp in range(0x202A, 0x202F)})
FORBIDDEN.update({cp: "BIDIRECTIONAL ISOLATE" for cp in range(0x2066, 0x206A)})

SUFFIXES = {".md", ".yml", ".yaml", ".txt", ".go", ".sql", ".json", ".py", ".sh"}
SKIP_DIRS = {".git", "node_modules", "vendor", ".venv", "third_party"}


def scan(text):
    """Yield (line_no, col_no, codepoint, name) for each forbidden character."""
    for line_no, line in enumerate(text.splitlines(), 1):
        for col_no, ch in enumerate(line, 1):
            name = FORBIDDEN.get(ord(ch))
            if name:
                yield line_no, col_no, ord(ch), name


def self_test():
    """Positive control plus negative control.

    A checker never shown to detect anything is an assumption, not a check.
    """
    seeded = "Solution Overview" + chr(0x200B) + " - Design Partner Program"
    hits = list(scan(seeded))
    if len(hits) != 1 or hits[0][2] != 0x200B:
        print("SELF-TEST FAILED: detector did not fire on a seeded zero-width space")
        return 1
    if list(scan("ordinary ascii text - with a dash")):
        print("SELF-TEST FAILED: detector fired on clean input")
        return 1
    print("self-test ok: fires on the seeded character, silent on clean input")
    return 0


def main(argv):
    if "--self-test" in argv:
        return self_test()

    root = Path(__file__).resolve().parent.parent
    scanned = 0
    failures = 0

    for path in sorted(root.rglob("*")):
        if not path.is_file() or path.suffix not in SUFFIXES:
            continue
        if any(part in SKIP_DIRS for part in path.relative_to(root).parts):
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        scanned += 1
        for line_no, col_no, cp, name in scan(text):
            print(f"{path.relative_to(root)}:{line_no}:{col_no}: U+{cp:04X} {name}")
            failures += 1

    # Report the denominator. "0 found" across 0 files is not a result.
    print(f"checked {scanned} files, {failures} hidden characters found")
    if scanned == 0:
        print("ERROR: scanned no files - this check proved nothing")
        return 1
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

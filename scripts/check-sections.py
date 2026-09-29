#!/usr/bin/env python3
"""Verify that numbered Markdown sections are unique and that cross-references resolve.

Two defects, both found by hand and both introduced while adding a section to a
long document:

  - a new section reusing a number that already exists (6.5 twice, 6.6 twice)
  - a cross-reference to a section number that no longer exists after renumbering

Neither breaks a link, so check-links.py cannot see them, and neither breaks a
build. They just make the document quietly wrong -- which is this project's most
recurrent failure and the one worth a fitness function.

Deliberately NOT checked: whether numbering is gapless. A gap is a normal result
of deleting a section, and flagging it would train people to ignore this check.

Also NOT checked, and worth knowing: whether a reference points at the section it
MEANS. This validates resolution, not intent. A renumbering that leaves a
reference pointing at a section which still exists but now says something else
passes here -- that happened once, when 6.5 became 6.9 and a citation to the
fleet-periodicity evidence silently began pointing at the rules stage. Only a
reader catches that.

Usage:
    check-sections.py              scan the working tree
    check-sections.py --self-test  prove the extractors behave on known input
"""
import re
import sys
from pathlib import Path

# "### 6.4.1 Title" -> 6.4.1. Requires whitespace and a title after the number so
# that prose beginning with a numeral is not mistaken for a heading.
HEADING = re.compile(r"^#{2,6}\s+(\d+(?:\.\d+)*)\s+\S")

# A reference of the form section 6.4 or 6.4.1, written with the section sign.
REFERENCE = re.compile(r"§\s?(\d+(?:\.\d+)*)")

SKIP_DIRS = {".git", "node_modules", "vendor", ".venv", "third_party"}


def headings_in(text):
    """Yield (line_no, number) for every numbered heading."""
    for line_no, line in enumerate(text.splitlines(), 1):
        m = HEADING.match(line)
        if m:
            yield line_no, m.group(1)


def references_in(text):
    """Yield (line_no, number) for every section cross-reference."""
    for line_no, line in enumerate(text.splitlines(), 1):
        for num in REFERENCE.findall(line):
            yield line_no, num


def self_test():
    """Positive controls first: a check that has never detected anything is an assumption."""
    doc = "\n".join([
        "## 1 First",
        "### 1.1 Nested",
        "text mentioning 1.2 without the sign, which is not a reference",
        "see " + chr(0xA7) + "1.1 and " + chr(0xA7) + " 9.9",
        "#not a heading",
        "## 1 Duplicate",
    ])

    got = [n for _, n in headings_in(doc)]
    if got != ["1", "1.1", "1"]:
        print(f"SELF-TEST FAILED: headings extracted {got}")
        return 1

    refs = sorted({n for _, n in references_in(doc)})
    if refs != ["1.1", "9.9"]:
        print(f"SELF-TEST FAILED: references extracted {refs}")
        return 1

    # Negative control: a bare number in prose must not read as a reference.
    if any(n == "1.2" for _, n in references_in(doc)):
        print("SELF-TEST FAILED: a bare number in prose was read as a reference")
        return 1

    dupes = duplicates(list(headings_in(doc)))
    if [n for n, _ in dupes] != ["1"]:
        print(f"SELF-TEST FAILED: duplicate detection returned {dupes}")
        return 1

    print("self-test ok: finds duplicate section numbers and dangling references, "
          "ignores bare numbers in prose")
    return 0


def duplicates(headings):
    """Return [(number, [line_no, ...]), ...] for numbers used more than once."""
    seen = {}
    for line_no, num in headings:
        seen.setdefault(num, []).append(line_no)
    return sorted((n, lines) for n, lines in seen.items() if len(lines) > 1)


def main(argv):
    if "--self-test" in argv:
        return self_test()

    root = Path(__file__).resolve().parent.parent
    checked_headings = 0
    checked_refs = 0
    failures = 0

    docs = []
    for path in sorted(root.rglob("*.md")):
        if any(part in SKIP_DIRS for part in path.relative_to(root).parts):
            continue
        docs.append((path.relative_to(root), path.read_text(encoding="utf-8")))

    # Duplicates are per-document: two files may each have a section 3.
    #
    # References are resolved against the UNION of every document's sections,
    # because cross-document references are the norm here -- README and
    # ARCHITECTURE both cite MVP-DESIGN's numbering, and resolving per-file
    # reported ten of those as dangling. The check is weaker for it, and still
    # catches the defect it exists for: a reference left behind by renumbering
    # resolves nowhere at all.
    defined = set()
    for rel, text in docs:
        headings = list(headings_in(text))
        checked_headings += len(headings)
        defined.update(num for _, num in headings)
        for num, lines in duplicates(headings):
            print(f"{rel}: section {num} is used {len(lines)} times, at lines "
                  f"{', '.join(str(n) for n in lines)}")
            failures += 1

    for rel, text in docs:
        for line_no, num in references_in(text):
            checked_refs += 1
            if num not in defined:
                print(f"{rel}:{line_no}: reference to section {num}, which no document defines")
                failures += 1

    print(f"checked {checked_headings} numbered sections and {checked_refs} references, {failures} problems")
    if checked_headings == 0:
        print("ERROR: found no numbered sections - this check proved nothing")
        return 1
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

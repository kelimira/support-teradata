#!/usr/bin/env python3
"""Apply a recorded corpus of mutations to a package and report which survive.

A mutation score quoted in a commit message is a claim about a check nobody else
can re-run. This makes the corpus a file in the repository, so the number can be
reproduced, extended, and -- most importantly -- so a mutant that was killed once
stays killed. Several findings in this project were mutants that survived a
suite whose author believed it covered them.

A mutation that does not compile is a TYPO, not a finding, and is reported as
such rather than counted as killed. That distinction has mattered twice.

Usage:
    mutate.py <corpus-file>          run every mutation in the corpus
    mutate.py <corpus-file> --list   show what is in it, change nothing
    mutate.py --self-test            prove the parser and the runner work

Corpus format -- blocks separated by lines beginning '### ':

    ### name of the mutation
    file: internal/retention/assess.go
    --- from
    the exact text to replace
    --- to
    what to replace it with
    --- end

Environment:
    QUELL_PG_DSN, QUELL_PG_DISPOSABLE are passed through, so live tests
    participate. Without them the live tests skip and the score is a claim about
    a much smaller suite -- which the runner says out loud rather than hiding.
"""
import os
import shutil
import signal
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# -timeout IS NOT OPTIONAL HERE, and this tool learned it the hard way twice.
#
# A mutation can remove a TERMINATION CONDITION -- an attempt limit, a loop
# bound -- and such a mutant does not fail, it HANGS. Without an explicit
# timeout the run stalls at Go's ten-minute default per package, or waits on
# the subprocess timeout below, and either way the battery stops reporting
# instead of recording a survivor.
#
# It happened during a hand-run battery on cmd/quell-stream: removing the
# supervisor's attempt limit looped, the run was killed, and the mutation was
# left on disk. The lesson went into a commit message and never into this file,
# which is why a review found `go test` here still bare afterwards.
#
# Two minutes is comfortably above the suite's honest runtime and far below the
# 600s subprocess timeout, so a hang is reported as a killed-by-timeout mutant
# rather than as the tool falling over.
GO_TEST = ["go", "test", "-count=1", "-timeout", "120s", "./..."]


def parse(text):
    """Yield {name, file, frm, to} for each block. Raises on a malformed corpus."""
    blocks, current, section = [], None, None
    for lineno, line in enumerate(text.splitlines(), 1):
        if line.startswith("### "):
            if current:
                blocks.append(finish(current, lineno))
            current, section = {"name": line[4:].strip(), "frm": [], "to": []}, None
            continue
        if current is None:
            if line.strip() and not line.startswith("#"):
                raise ValueError(f"line {lineno}: content before the first '### ' block")
            continue
        if line.startswith("file:"):
            current["file"] = line[5:].strip()
        elif line == "--- from":
            section = "frm"
        elif line == "--- to":
            section = "to"
        elif line == "--- end":
            section = None
        elif section:
            current[section].append(line)
    if current:
        blocks.append(finish(current, 0))
    return blocks


def finish(b, lineno):
    if "file" not in b:
        raise ValueError(f"mutation {b['name']!r} has no 'file:' line")
    if not b["frm"]:
        raise ValueError(f"mutation {b['name']!r} has an empty 'from' section")
    return {"name": b["name"], "file": b["file"],
            "frm": "\n".join(b["frm"]), "to": "\n".join(b["to"])}


def run(cmd, timeout=600):
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, timeout=timeout).returncode


def self_test():
    corpus = "\n".join([
        "### swap a comparison",
        "file: a.go",
        "--- from",
        "if x > y {",
        "--- to",
        "if x >= y {",
        "--- end",
        "### delete a guard",
        "file: b.go",
        "--- from",
        "return err",
        "--- to",
        "--- end",
    ])
    got = parse(corpus)
    if len(got) != 2:
        print(f"SELF-TEST FAILED: parsed {len(got)} blocks, want 2")
        return 1
    if got[0]["frm"] != "if x > y {" or got[0]["to"] != "if x >= y {":
        print(f"SELF-TEST FAILED: first block is {got[0]}")
        return 1
    # A deletion -- an empty 'to' -- is legal and must not be read as malformed.
    if got[1]["to"] != "":
        print(f"SELF-TEST FAILED: deletion parsed as {got[1]['to']!r}")
        return 1
    for bad, why in [("nothing\n", "content before the first block"),
                     ("### x\n--- from\ny\n--- end\n", "missing file:"),
                     ("### x\nfile: a.go\n--- from\n--- end\n", "empty from")]:
        try:
            parse(bad)
        except ValueError:
            continue
        print(f"SELF-TEST FAILED: accepted a corpus with {why}")
        return 1
    print("self-test ok: parses blocks and deletions, rejects malformed corpora")
    return 0


def main(argv):
    if "--self-test" in argv:
        return self_test()
    if not argv:
        print(__doc__)
        return 1

    corpus_path = ROOT / argv[0]
    mutations = parse(corpus_path.read_text(encoding="utf-8"))

    if "--list" in argv:
        for m in mutations:
            print(f"{m['name']}  ({m['file']})")
        print(f"{len(mutations)} mutations")
        return 0

    if not os.environ.get("QUELL_PG_DSN"):
        print("NOTE: QUELL_PG_DSN is unset, so live tests will skip. The score below "
              "describes a smaller suite than CI runs.\n")

    # Baseline first. A corpus run against a red suite reports every mutant as
    # killed, which is the vacuous-check failure applied to mutation testing --
    # and it happened during a review of this very package.
    print("baseline: ", end="", flush=True)
    if run(GO_TEST) != 0:
        print("FAILED. The suite is red before any mutation; nothing below would mean anything.")
        return 1
    print("green\n")

    # Snapshot the tree as it is NOW, not as clean. This runs against
    # uncommitted work more often than not -- that is the point of it -- so the
    # question is whether the run CHANGED anything, not whether the tree started
    # tidy. The first version required clean and cried wolf on its own author.
    before = subprocess.run(["git", "status", "--porcelain"], cwd=ROOT,
                            capture_output=True, text=True).stdout

    backup = Path(tempfile.mkdtemp(prefix="mutate-"))
    survived, killed, typos, stale = [], 0, [], []

    # SIGTERM must run the restore, and by default it does not.
    #
    # Python raises KeyboardInterrupt on Ctrl-C, so `finally` runs and the
    # mutation is put back. SIGTERM merely ends the process, so it does not --
    # and SIGTERM is how a timeout, a CI cancellation and `kill` all arrive. A
    # run killed that way LEAVES THE SOURCE TREE MUTATED, which is how a mutant
    # gets committed by the next `git add -A`.
    #
    # Measured: a killed run left internal/pipeline/pipeline.go with its
    # Checkpointer wiring deleted, and the next full test run reported the suite
    # red for no visible reason -- the tree, not the code, was wrong.
    #
    # Raising SystemExit from the handler turns the signal into an ordinary
    # unwind, so every `finally` below runs exactly as it does on Ctrl-C.
    def terminated(signum, _frame):
        raise SystemExit(f"mutate.py: terminated by signal {signum}; restoring the tree")

    previous_sigterm = signal.signal(signal.SIGTERM, terminated)
    try:
        for m in mutations:
            target = ROOT / m["file"]
            original = target.read_text(encoding="utf-8")
            shutil.copy2(target, backup / target.name)

            if m["frm"] not in original:
                # STALE, NOT A TYPO, and the difference decides the exit code.
                #
                # A mutant that does not compile is a badly written mutant: it
                # never tested anything and nothing is lost. A mutant whose
                # anchor no longer matches was testing something YESTERDAY and
                # has silently stopped -- the code moved out from under it, and
                # the corpus quietly covers less than its name says.
                #
                # That is not hypothetical. Rewriting two lines in observe.go
                # dropped this corpus from 26 valid mutants to 24 and the run
                # still reported "0 survived", which reads as complete. It was
                # caught by noticing a count had changed, which is not a
                # mechanism. Now it fails.
                stale.append(m["name"])
                print(f"  {m['name']:<52} ANCHOR NO LONGER MATCHES")
                continue

            try:
                target.write_text(original.replace(m["frm"], m["to"], 1), encoding="utf-8")
                if run(["go", "build", "./..."]) != 0:
                    typos.append((m["name"], "did not compile"))
                    print(f"  {m['name']:<52} DID NOT COMPILE (a typo, not a mutant)")
                elif run(GO_TEST) == 0:
                    survived.append(m["name"])
                    print(f"  {m['name']:<52} SURVIVED")
                else:
                    killed += 1
                    print(f"  {m['name']:<52} killed")
            finally:
                target.write_text(original, encoding="utf-8")
    finally:
        signal.signal(signal.SIGTERM, previous_sigterm)
        shutil.rmtree(backup, ignore_errors=True)

    valid = killed + len(survived)
    print(f"\n{killed} killed, {len(survived)} survived of {valid} valid mutants; "
          f"{len(typos)} did not compile; {len(stale)} anchors no longer match")
    for name in survived:
        print(f"  SURVIVED: {name}")
    for name in stale:
        print(f"  STALE: {name}")
    if stale:
        print("\nA stale anchor is COVERAGE THAT SILENTLY WENT AWAY. The code it "
              "pinned has moved; re-point it or delete it deliberately, but do not "
              "leave the corpus claiming to cover what it no longer touches.")

    after = subprocess.run(["git", "status", "--porcelain"], cwd=ROOT,
                           capture_output=True, text=True).stdout
    if after != before:
        print("\nERROR: this run changed the working tree. A mutation was not restored:")
        for line in sorted(set(after.splitlines()) ^ set(before.splitlines())):
            print(f"  {line}")
        return 1

    return 1 if (survived or stale) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

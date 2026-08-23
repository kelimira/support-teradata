.PHONY: help build test test-race fixtures corpus corpus-gen separation boundary check-docs check demo demo-auto ui-test benign-check demo-validate demo-check record-demo

help:
	@echo "Quell - available targets"
	@echo ""
	@echo "  build         compile all packages"
	@echo "  test          unit tests"
	@echo "  test-race     unit tests under the race detector"
	@echo "  fixtures      regenerate the golden envelope fixtures"
	@echo "  check-docs    self-test the checkers, then scan the tree"
	@echo "  check         everything CI runs"
	@echo ""
	@echo "  corpus        replay the behavioural corpus and print the result"
	@echo "  corpus-gen    regenerate testdata/corpus, then show the diff"
	@echo "  separation    feature table per scenario, and whether the risky pairs differ"
	@echo "  boundary      how far each estimator misses the transaction where an attack began"
	@echo "  demo          narrated demo: ordinary work is silent, one transaction is not"
	@echo "  demo-auto     the same demo without the pauses, for recording"
	@echo "  demo-validate will the demo work? both paths, the board, and the failure modes"
	@echo "  ui-test       drive the dashboard through a real browser (nightly, not in check)"
	@echo "  demo-check    demo-validate + ui-test: run this after touching the demo path"
	@echo "  record-demo   record the backup video: terminal and dashboard, side by side"
	@echo "  benign-check  false positives on a live database, with a positive control"
	@echo "  rules         M2 exit gate: findings on the malicious corpus, none on the benign"
	@echo ""
	@echo "Arriving with M2:"
	@echo "  corpus-ablate corpus with each discriminator disabled"

build:
	go build ./...

test:
	go vet ./...
	go test ./...

test-race:
	go test -race ./...

# Golden fixtures are generated so their bytes are canonical by construction.
# Review the diff after running this: a change here is a change to the wire
# format, and every stored record downstream depends on it.
fixtures:
	go test ./internal/evidence -run TestGolden -update
	@git --no-pager diff --stat -- testdata/envelopes || true

# Deterministic: the same fixtures always produce the same bytes, so the output
# is usable as a regression artifact and not only as something to read.
corpus:
	go run ./cmd/quell-replay testdata/corpus

# Regenerating an unchanged corpus is a no-op. Review this diff: the scenarios
# and the committed evidence are meant to describe the same thing.
corpus-gen:
	go test ./internal/corpus -run TestCorpusMatchesDisk -update-corpus
	@git --no-pager diff --stat -- testdata/corpus || true

# No thresholds, no verdicts. Asks only whether a signal exists.
separation:
	go run ./cmd/quell-separation

# Runs the measurement as a test rather than a separate command: the numbers
# and the gate that judges them should not be able to drift apart.
# The whole package, not -run TestHarness: that pattern matched two of eight
# tests and none of the controls, so the figures the design quotes were not
# reproducible from the command the design names.
boundary:
	go test ./internal/boundary -v

# M2's exit gate. Same reasoning as `boundary`: the measurement and the gate that
# judges it live in one place so they cannot drift apart. A false positive on the
# benign corpus fails the build; a false negative is reported and does not, because
# the two are not symmetric — see docs/MVP-DESIGN.md 6.6.
rules:
	go test ./internal/rules -run AgainstTheCorpus -v

check-docs:
	@python3 scripts/check-text.py --self-test
	@python3 scripts/check-links.py --self-test
	@python3 scripts/check-sections.py --self-test
	@python3 scripts/check-text.py
	@python3 scripts/check-links.py
	@python3 scripts/check-sections.py

# The demo. Three beats: a database with work in it, ordinary work that raises
# nothing, and one destructive transaction that raises a specific finding.
# Beat 2 runs before beat 3 deliberately -- "how often does this fire on my
# nightly purge" is the question the room actually has.
demo:
	bash scripts/demo.sh

# No pauses, for recording.
demo-auto:
	bash scripts/demo.sh --auto

# Is the demo going to work in front of people? Both paths, the dashboard, and
# the failure modes -- including negative controls, so a harness that cannot
# detect a broken demo cannot report a working one. The nightly runs this too.
demo-validate:
	bash scripts/demo-validate.sh

# The evidence for the central claim: does Quell stay quiet on a real database
# doing ordinary work? Drives ten benign jobs, grades every capture, and runs a
# positive control so a zero cannot come from a check that could not fire.
benign-check:
	bash scripts/benign-check.sh

# Dashboard tests, through a real browser. Not part of `check`: it needs a
# browser download, and the failure it exists to catch -- a dashboard that
# renders perfectly while polling the wrong host -- is a nightly concern, not a
# per-commit one. Needs dbwatch's demo/web_ui.html; set QUELL_UI_HTML if it is
# not at the default path.
#
# Hermetic: it posts fixtures. It proves the PAGE renders our findings. It does
# NOT prove the demo still fills the board -- see demo-check.
ui-test:
	npm install --no-save playwright
	npx playwright install chromium
	node scripts/ui_test.js

# The recorded backup docs/DEMO.md tells you to have. Unattended, ~1 minute:
# terminal and dashboard side by side, plus each on its own. Needs asciinema,
# agg and ffmpeg alongside the usual demo prerequisites.
record-demo:
	bash scripts/record-demo.sh recordings

# Everything that must be true before the demo is shown to anyone, and the
# thing to run after touching anything the demo goes through.
#
# The two halves catch different failures and neither substitutes for the other:
# demo-validate drives the real pipeline against a real database and checks what
# the API returns; ui-test drives a real browser and checks what a viewer SEES.
# A connector change that stops the board filling passes ui-test. A page whose
# API_URL points at the wrong host passes demo-validate.
demo-check: demo-validate ui-test

check: check-docs test test-race

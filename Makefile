.PHONY: help build test test-race fixtures corpus check-docs check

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
	@echo "  corpus        replay the fixture corpus and print the result"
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
	go run ./cmd/quell-replay testdata/envelopes

check-docs:
	@python3 scripts/check-text.py --self-test
	@python3 scripts/check-links.py --self-test
	@python3 scripts/check-text.py
	@python3 scripts/check-links.py

check: check-docs test test-race

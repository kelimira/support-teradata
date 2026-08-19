.PHONY: help check-docs

help:
	@echo "Quell - available targets"
	@echo ""
	@echo "  check-docs    self-test the checkers, then scan the tree"
	@echo ""
	@echo "Arriving with M1 (see CLAUDE.md, command surface):"
	@echo "  build         single binary"
	@echo "  test          unit + property tests"
	@echo "  test-race     -race over shared state"
	@echo "  corpus        replay the fixture corpus, emit a results table"
	@echo "  corpus-ablate corpus with each discriminator disabled"

check-docs:
	@python3 scripts/check-text.py --self-test
	@python3 scripts/check-links.py --self-test
	@python3 scripts/check-text.py
	@python3 scripts/check-links.py

#!/usr/bin/env bash
# Bundles the repository for review by a reader who cannot clone it.
#
# The repository is private, so an outside reviewer gets files or nothing. This
# writes three bundles rather than one, because the question "are the tests real?"
# is answered by reading tests against source, and a single 35k-line file makes a
# reviewer choose what to drop -- badly, and silently.
#
#   scripts/review-bundle.sh [out-dir]
set -euo pipefail

OUT="${1:-../quell-review}"
mkdir -p "$OUT"

emit() { # emit <title> <out-file> <find-args...>
  local title="$1" dest="$2"; shift 2
  { printf '# %s\n\nGenerated from quell @ %s\n' "$title" "$(git rev-parse --short HEAD)"
    while IFS= read -r f; do
      printf '\n\n## `%s`\n\n```go\n' "${f#./}"; cat "$f"; printf '```\n'
    done < <(find . "$@" -not -path './.git/*' | sort)
  } > "$dest"
  printf '  %-28s %6s lines\n' "$(basename "$dest")" "$(wc -l < "$dest" | tr -d ' ')"
}

emit "Quell — production source"  "$OUT/quell-source.md" -name '*.go' -not -name '*_test.go'
emit "Quell — tests"              "$OUT/quell-tests.md"  -name '*_test.go'

{ printf '# Quell — documents\n\nGenerated from quell @ %s\n' "$(git rev-parse --short HEAD)"
  for f in docs/CODE-REVIEW-BRIEF.md docs/reviews/REVIEW-RESPONSE.md docs/reviews/REVIEW-RESPONSE-R2.md docs/reviews/REVIEW-RESPONSE-R3.md docs/reviews/REVIEW-RESPONSE-R4.md docs/reviews/REVIEW-RESPONSE-R5.md docs/reviews/REVIEW-RESPONSE-R6.md docs/reviews/REVIEW-RESPONSE-R7.md docs/reviews/REVIEW-RESPONSE-R8.md CLAUDE.md docs/MVP-DESIGN.md docs/MVP-REQUIREMENTS.md README.md; do
    [ -f "$f" ] || continue
    printf '\n\n---\n\n# FILE: %s\n\n' "$f"; cat "$f"
  done
} > "$OUT/quell-docs.md"
printf '  %-28s %6s lines\n' "quell-docs.md" "$(wc -l < "$OUT/quell-docs.md" | tr -d ' ')"

echo "written to $(cd "$OUT" && pwd)"

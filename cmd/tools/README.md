# Lab instruments

These measure. They never ship, and nothing in the product imports them.

| command | what it measures |
|---|---|
| `quell-capture` | what a real workload's write-ahead log carries, transaction by transaction — the denominator behind the benign-corpus figures (`scripts/benign-check.sh`) |
| `quell-replay` | the labelled corpus through the real pipeline, deterministically (`make corpus`) |
| `quell-separation` | the feature table per scenario, and whether the risky pairs differ (`make separation`) |

The product is one directory up: `quell-stream` (owns the replication slot and
the acknowledgement), `quell-publish` (the bus seam), `quell` (the detectors),
and `quell-ui` (the demo's incident view, serving the platform's own page).

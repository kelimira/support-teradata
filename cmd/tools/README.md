# Lab instruments

These measure. They never ship, and nothing in the product imports them.

| command | what it measures |
|---|---|
| `quell-capture` | what a real workload's write-ahead log carries, transaction by transaction — the denominator behind the benign-corpus figures (`scripts/benign-check.sh`) |
| `quell-replay` | the labelled corpus through the real pipeline, deterministically (`make corpus`) |
| `quell-separation` | the feature table per scenario, and whether the risky pairs differ (`make separation`) |
| `quell-attack` | whether a watched database's attack reaches the UI: stages one -- `encrypt`, `overwrite`, `delete` or `truncate`, of `-rows` rows -- on a table it creates itself, after the agent has sampled its size. `-cleanup` drops only its own tables |

The product is one directory up: `quell-stream` (owns the replication slot and
the acknowledgement), `quell-publish` (the bus seam), `quell` (the detectors),
and `quell-ui` (the demo's incident view, serving the platform's own page).


### Stored-value corruption

`quell-attack -kind corrupt` creates its own table, seeds intact gzip values, then damages the
selected percentage by truncating the checksum trailer. `-negative` preserves the intact values.
Discover that table in Database Scans and run **Corruption** against it: damaged values should read
**Corrupted**, while the negative control is inconclusive for corruption. This requires a native ED sidecar using
`AnalyzeFile` with corruption detection enabled; the legacy Python sidecar only supports encryption. The tool does not modify
pre-existing customer tables.

# Database monitoring agent 0.1.14

- A database keeps its record, history and key through a PostgreSQL major-version upgrade or a restore. Both give the server a new system identifier, which used to make the agent stop with "another server is registered under this database name". The agent now asks the server to move the record to the new identifier. The server does so only for the database's own key, at the same host and port, once the old server's agent has gone quiet. It then re-creates its replication slot if the upgrade removed it. See `docs/MAJOR-UPGRADE.md`.
- `ELASTIO_DBMON_REBIND_ALLOW_HOST_CHANGE=true` permits that move when the database was restored to a new endpoint.
- When the server refuses a move, the agent stops and logs the server's reason and what to do.
- Every addition is an optional field. The protocol version is unchanged. An older server never offers a rebind, so this agent behaves exactly as 0.1.13 with it.
- Fewer false alarms from queue and lease tables. For its first 14 days the agent learns which tables of this database routinely lose most of their rows in one window, and how many rows they lose. After that, such a table losing no more than twice its learned maximum no longer raises a bulk-deletion finding; the finding is kept as suppressed, with the reason. Every other table is judged as before. During the learning period nothing changes. Set `ELASTIO_DBMON_LEARN_DAYS` to change the period, or to `0` to turn learning off.
- Teradata databases support on-demand encryption and corruption scans. The agent connects through `teradata://` URLs with mandatory `ELASTIO_DBMON_SCAN_ONLY=true` and `ELASTIO_DBMON_ON_DEMAND_ED=true`. Scans execute under `LOCKING ROW FOR ACCESS NOWAIT` for per-table consistency without blocking concurrent database writers. Live replication streaming is not supported. See `docs/ON-DEMAND-ED.md`.

# Database monitoring agent 0.1.13

- Each finding now names the last commit before the destruction it observed (transaction id, commit position and time) and how many transactions in its window followed that commit. This is the commit that precedes the first destructive one, read from the stream; it is not an estimate of when an attack began. When the destruction starts a window, the agent reads that commit back from its own ledger, or sends its position alone if the ledger no longer holds it.
- A window that raised anything now lists its commits in order, each with per-table insert, update, delete and truncate counts and whether it was destructive. No keys or values are included. At most 200 are sent, the ones nearest the destruction, and the list says when it is partial.
- Encrypted columns name the first and last transaction that contributed values to the verdict.
- Heartbeats report how far behind the primary the agent reads (`lag_seconds`), measured from the primary's clock on the latest keepalive or data frame.
- Every addition is an optional field. The protocol version is unchanged, and older servers ignore the new fields.

# Database monitoring agent 0.1.12

- If PostgreSQL stops sending anything on the replication stream, the agent now reports it as degraded after one minute and reconnects after two, instead of reporting a healthy stream while the server holds write-ahead log. Nothing is acknowledged that was not durably received, and nothing is lost or counted twice across the reconnect.
- Release integrity: the encryption detector image is signed as built (0.1.11's detector image was published unsigned).

# Database monitoring agent 0.1.11

- The deployment updater now reaches Elastio: its requests carry their own User-Agent, which Elastio's edge requires. The 0.1.10 updater could not check in, so "Update to latest" never became available.
- A failed updater check-in now says what failed (an HTTP status, a network error, or the update itself), without URLs or credentials.
- Agent upgrades started from Elastio download and verify the new image through Elastio's registry, using a short-lived credential Elastio issues for this agent; public ECR remains the fallback.

# Database monitoring agent 0.1.10

- Separate encryption and corruption scans with progress and scan intensity controls.
- Corruption detection for complete sampled replicated values and manual read scans using unchanged native ED.
- Read scans handle tables with different column counts on reused PostgreSQL connections and preserve valid encryption batches at the end of columns.
- Corruption findings count distinct confirmed sampled rows when row identity is known and report observed commit times.
- Server database discovery and monitoring for selected databases; managed replication state survives authentication and feature interruptions.
- Signed latest-only deployment updater for ECS, Docker Compose and VM/systemd, controlled by Elastio.
- The updater ships as its own signed image for ECS/Fargate, where it runs daemonless beside the agent (`updater = true` in the Terraform module).

Native ED is required for corruption detection. No corruption-clean certificates are issued. Deployment updater bootstrap and local signing trust are required for UI upgrades.

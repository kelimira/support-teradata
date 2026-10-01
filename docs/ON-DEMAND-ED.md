# On-demand ED scans

The tab order is **Detections → ED Scans → Databases**. `/database-monitoring?tab=ed-scans`
survives reload. The extension is default-off under `database-ed-scans` in both UI and server.
It becomes available after the matching agent and shared-services changes deploy and the
contract is reviewed. A disabled or missing API never supplies fixture jobs or clean results.

The fresh UAT swagger capture at `https://uat.development.elastio.us/documentation/json`
on 2026-10-01T16:58:17Z contained 392 paths, 1,603,231 bytes, SHA-256
`2868a9aaf54fae788b4330c7e644e0c96705a389045534b5907132853ab6590c`.
It serves the existing database-monitoring API, but does not yet serve the new ED routes.
The schemas and routes are specified in shared-services `internal/dbmonitor/openapi.yaml`
and `agent-openapi.yaml`, mirrored by the agent's `api/agent/openapi.yaml`.

## Workflow

1. Select up to ten registered databases. Filter database names on the current page or use a pattern such as `orders*`. Next/Previous browse catalogs larger than 200 databases; selections persist across pages.
2. **Discover selected databases** queues a catalog-only task for each database. Discovery returns
   schema, table, OID, SELECT access, estimated rows and storage. It does not issue COUNT or ANALYZE.
   Ordinary tables and leaf partitions are listed; scans use ONLY so inherited/partitioned rows
   are not counted twice. Discovery is bounded to 5,000 tables per database.
3. Filter the discovered table names. Literal input is a substring search; a pattern containing
   `*` or `?` matches the whole `schema.table`. Commas form a union, for example
   `public.*, sales.order_?, *_archive`. Preview matches, select matching tables, select all
   discovered tables for a database-wide scan, or adjust individual checkboxes. Unreadable tables
   cannot be selected. The request contains frozen OIDs and the discovery job ID, not a SQL predicate.
   A renamed/replaced table fails identity verification inside the scan snapshot.
4. Review catalog estimates and a pacing estimate (estimated batches × pause). It excludes query
   execution and ED processing and is explicitly not a measured runtime. Choose low impact
   (500 ms), extra gentle (2 sec), or faster (100 ms) pacing. Unknown statistics stay unknown.
5. Start one job per selected database. Each has its own progress, cancellation, result and
   certificate. Catalogs expire after 15 minutes and the server revalidates selection and access.
6. Track scanned rows/bytes and finished tables. Percentage and remaining time are estimates from
   catalog rows and observed elapsed time; completion is only declared after successful commit and
   a complete report. The latest fifty jobs per selected database are shown.
7. Review per-table outcomes and download the JSON report. Only a fully classified, complete, clean
   snapshot is eligible for an Elastio certificate. An eligible report without a configured signing
   key says that issuance has not happened; it never creates a browser-issued certificate.

## Agent behavior and database load

The existing ED `content.Analyzer` and gRPC client are reused, including transport decoding,
private task-local scratch files and cleanup. The new reader feeds bounded chunks without
sampling. Empty values do not accumulate. No row content or database credential is uploaded.

An independent worker polls the agent-bound outbound `/ed/work` route. PostgreSQL-backed leases
and a unique active-job index serialize jobs across server replicas. A database advisory lock
prevents two deployed workers from scanning the same database concurrently. Discovery and ED reads
use an ordinary connection separate from replication ingestion. No slot or publication is created.

Defaults and enforced bounds:

| Control | Default | Bound |
| --- | --- | --- |
| Concurrent SQL scans | 1 per database | Database advisory lock and one worker |
| Rows per FETCH | 64 | 16–64 |
| Pacing pause | 500 ms | 100–5,000 ms; slow batches add a longer pause |
| Query timeout | 5 sec | Every scan statement |
| Lock timeout | 250 ms | Every scan statement |
| Parallel query workers | 0 | Disabled for scans |
| Snapshot/job lifetime | 15 min | 30–900 sec configurable through API |
| Column count | 64 | Wider tables fail with an explicit result |
| Value text size | 8 KiB | Larger values excluded, report becomes inconclusive |
| ED chunk size | ≤128 KiB | Bounded before calling the existing analyzer |

A read-only REPEATABLE READ transaction supplies one database snapshot for the selected scope.
It does hold ACCESS SHARE locks and can delay vacuum cleanup while alive; the lock and duration
bounds limit that cost. This is a controlled added read load, not a promise of zero impact.
Scopes whose pacing estimate approaches the deadline should be narrowed or use faster pacing.
An interrupted, timed-out, row-security-protected or partially classifiable scope is not clean.
Row-level security is refused rather than silently certifying only the rows visible to the login.

A worker reports progress no more often than every five seconds. Lost running workers expire after
 two minutes without updates and become failed, never clean or automatically rescanned under a new
snapshot. Cancellation is cooperative: the next progress acknowledgement cancels the SQL/ED context
and rolls back. Query, ED and overall deadlines bound a blocked acknowledgement. Queued work is
cancelled before it can be claimed.

## Read-only deployment

An existing agent with the ED sidecar can add `ELASTIO_DBMON_ON_DEMAND_ED=true`.
A standalone reader sets both `ELASTIO_DBMON_ON_DEMAND_ED=true` and
`ELASTIO_DBMON_SCAN_ONLY=true`. It needs `SERVER_URL`, `API_KEY`, `DATABASE_URL`,
`AGENT_NAME`, `ED_ADDR`, and `ED_SCRATCH_DIR` under the `ELASTIO_DBMON_` prefix.
Scan-only mode needs no ledger, slot, publication, REPLICATION privilege or IDENTIFY_SYSTEM.
Its registration is explicitly a scan-connection identity, not a PostgreSQL cluster identifier.
The heartbeat states that replication monitoring is off.

The database role needs CONNECT on the chosen database, USAGE on the selected schemas, and
SELECT on the selected tables. Future tables require the customer's chosen default grants.
The database login remains in the customer's deployment; the UI never asks for it.
The ED container and reader must share the scratch directory at exactly the same path.
The existing Terraform module can still deploy replication monitoring; deployments must add the
new reader environment variables and the ED sidecar/shared scratch volume before enabling this tab.

## Certificate semantics

Shared-services signs certificates with Ed25519, using the durable private key configured by
`ELASTIO_DBMON_ED_CERTIFICATE_KEY` (base64-encoded 64-byte Ed25519 private key). Supply this through
secret configuration, never through UI or public runtime settings. An absent key permits reports
but not certificate issuance. An invalid key makes certificate signing unavailable; completed reports remain available.

The certificate records Elastio as issuer, the server's issuance time, the database's snapshot
time, the job/database IDs, exact frozen scope, report SHA-256 and the public verification key.
The downloadable JSON contains a base64 `payload` holding the exact signed JSON bytes and a
base64 `signature`. Decode both, verify Ed25519 against the issuer's independently trusted public
key, and compare SHA-256 of the decoded `canonical_report` bytes to the report hash. The payload is encoded as a string so PostgreSQL JSONB cannot
reorder the signed bytes. A public key carried in the file alone does not establish issuer trust.
Database observation times and agent scan start/end times come from their respective clocks.

The statement certifies that ED found no encryption in the analyzed data of that scope at the
recorded snapshot. It does not certify malware, future database state, unselected tables, hidden
rows, omitted values or data ED could not classify. Encryption can begin immediately afterwards.

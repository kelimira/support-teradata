# On-demand ED scans

The tab order is **Detections → ED Scans → Databases**. `/database-monitoring?tab=ed-scans`
survives reload. The extension is default-off under `database-ed-scans` in both UI and server.
It becomes available after the matching agent and shared-services changes deploy and the
contract is reviewed. A disabled or missing API never supplies fixture jobs or clean results.

The fresh UAT swagger capture at `https://uat.development.elastio.us/documentation/json`
on 2026-10-01T20:14:53Z contained 396 paths, 1,611,724 bytes, SHA-256
`16031f355ed6366eba014b13adc36729875a6a5759006dac302af321ef9a8047`.
It serves discovery, scan creation, job listing and cancellation. The new scan type
and protocol version fields remain pending deployment and are capability-gated.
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
   execution and ED processing and is explicitly not a measured runtime. Choose encryption
   or corruption as separate scans. The styled intensity dropdown runs from Extra gentle
   through Low impact, Balanced, Aggressive and Ultra-aggressive. Low impact is the default.
   Unknown statistics stay unknown. Unsupported agents cannot select advanced profiles.
5. Start one job per selected database. Each has its own progress, cancellation, result and
   certificate. Catalogs expire after 15 minutes and the server revalidates selection and access.
6. Track scanned rows/bytes and finished tables. Percentage and remaining time are estimates from
   catalog rows and observed elapsed time; completion is only declared after successful commit and
   a complete report. The latest fifty jobs per selected database are shown.
7. Review per-table outcomes and download the JSON report. Only a fully classified, complete, encryption-clean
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
| Rows per FETCH | 64 | 16–256 on protocol version 2 |
| Pacing pause | 500 ms | 0–5,000 ms; slow batches add a longer pause except at zero |
| Query timeout | 5 sec | Every scan statement |
| Lock timeout | 250 ms | Every scan statement |
| Parallel query workers | 0 | Disabled for scans |
| Snapshot/job lifetime | 15 min | 30–3,600 sec configurable through API on version 2 |
| Column count | 64 | Wider tables fail with an explicit result |
| Value text size | 8 KiB | Larger values excluded, report becomes inconclusive |
| ED chunk size | ≤128 KiB | Bounded before calling the existing analyzer |

A read-only REPEATABLE READ transaction supplies one database snapshot for the selected scope.
It does hold ACCESS SHARE locks and can delay vacuum cleanup while alive; the lock and duration
bounds limit that cost. This is a controlled added read load, not a promise of zero impact.
Scopes whose pacing estimate approaches the deadline should be narrowed or use faster pacing.
An interrupted, timed-out, row-security-protected or partially classifiable scope is not clean.
Row-level security is refused rather than silently certifying only the rows visible to the login.

A worker reports its latest progress every three seconds, including while ED is processing a batch. Lost running workers expire after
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
Successful scan start, snapshot and completion times use the database clock so host clock skew does not invert the observation interval.

The statement records an agent-reported clean encryption scan of the chosen scope
at the recorded snapshot. Elastio signs the report but does not independently verify the
customer-side agent evidence. It does not certify malware, future database state, unselected
tables, hidden rows, omitted values or data ED could not classify. Encryption can begin
immediately afterwards.


## Separate corruption scans

Encryption continues to use the existing bounded content analyzer. Corruption uses the native
ED sidecar's `AnalyzeFile` API with corruption detection enabled and preserves each value's format boundaries. Text values
remain text; PostgreSQL bytea values are decoded from hex into their original bytes. Values are
never concatenated or sampled for integrity checks. Confirmed damaged content is Corrupted. All other classifications are inconclusive for corruption;
AnalyzeFile does not return an independent corruption all-clear verdict, so corruption scans never
receive clean certificates. A damaged-gzip capability probe withholds corruption scans when a
legacy Python sidecar ignores the corruption flag.

Intensity profiles (least to most aggressive) are 16 rows/2,000 ms, 64/500, 128/200,
256/50 and 256/0. Ultra-aggressive removes deliberate pacing but retains query, lock,
connection and value-size bounds. It can substantially increase database load.

The lab tool's `corrupt` case seeds an intact gzip bytea value and truncates its integrity trailer
for the positive case. Its negative control retains the intact bytes. Native detector tests and
real PostgreSQL/agent/service tests cover both results and refusal to certify unsupported data.

Replication monitoring also detects corruption with the same native AnalyzeFile
API, independently of encryption and bulk overwrite thresholds. On-demand scans
check selected stored values; replicated monitoring checks a bounded sample of
new inserts and updates. Both report confirmed corruption separately from
ciphertext. A sampled replicated finding never earns a clean certificate.

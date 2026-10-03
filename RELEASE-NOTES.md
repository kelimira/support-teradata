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

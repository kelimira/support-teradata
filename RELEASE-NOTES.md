# Database monitoring agent 0.1.10

- Separate encryption and corruption scans with progress and scan intensity controls.
- Corruption detection for complete sampled replicated values and manual read scans using unchanged native ED.
- Read scans handle tables with different column counts on reused PostgreSQL connections and preserve valid encryption batches at the end of columns.
- Corruption findings count distinct confirmed sampled rows when row identity is known and report observed commit times.
- Server database discovery and monitoring for selected databases; managed replication state survives authentication and feature interruptions.
- Signed latest-only deployment updater for ECS, Docker Compose and VM/systemd, controlled by Elastio.
- The updater ships as its own signed image for ECS/Fargate, where it runs daemonless beside the agent (`updater = true` in the Terraform module).

Native ED is required for corruption detection. No corruption-clean certificates are issued. Deployment updater bootstrap and local signing trust are required for UI upgrades.

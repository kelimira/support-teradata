# quell-agent on AWS Fargate

One agent, watching one PostgreSQL database, reporting to one server. Copy
this directory into your Terraform, fill in the module call below, apply.

## Before you apply

**Run the SQL first.** The agent never creates a replication slot or a
publication; it attaches to ones that exist. The product shows the exact
statements for your database when you add the agent: a role with
`REPLICATION`, a publication, and a slot created with the `pgoutput` plugin.
If the slot does not exist when the task starts, the agent exits with status 1
and ECS restarts it until it does.

**The subnets must reach two places.** The database, on its port, from the
security groups you pass in; and the server URL, which is on the internet.
Private subnets need a NAT gateway for the second. Without one, set
`assign_public_ip = true` and use subnets with an internet gateway route.
A subnet that reaches only one of the two produces an agent that starts,
logs a connection error, and is restarted for ever.

## Usage

```hcl
module "quell_agent" {
  source = "./aws-fargate"

  name         = "orders-db-prod"
  server_url   = "https://<your tenant>.app.elastio.com"
  api_key      = var.quell_api_key      # from the product, when you add the agent
  database_url = var.quell_database_url # postgres://user:pass@host:5432/dbname

  subnet_ids         = ["subnet-0123456789abcdef0", "subnet-0fedcba9876543210"]
  security_group_ids = ["sg-0123456789abcdef0"]

  # Optional; these are the defaults.
  slot               = "elastio_monitor"
  publication        = "elastio_monitor"
  image              = "ghcr.io/kelimira/quell-agent:0.1.0"
  assign_public_ip   = false
  log_retention_days = 7
  tags               = {}
}
```

Pass `api_key` and `database_url` as sensitive variables or from your own
secret store; they land in two Secrets Manager secrets the module creates and
are read by ECS at task launch. They do not appear in the task definition.

## What it creates

- An ECS cluster named after `name`, with Container Insights off.
- A CloudWatch log group, `/quell/agent/<name>`.
- Two Secrets Manager secrets: the API key and the database URL.
- An execution role with `AmazonECSTaskExecutionRolePolicy` and permission to
  read exactly those two secrets. An empty task role, because the agent makes
  no AWS calls.
- A Fargate task definition: 0.25 vCPU, 0.5 GB, ARM64, read-only root
  filesystem, with `/var/lib/quell` mounted writable from the task's ephemeral
  storage for the ledger. Runs as uid 65532, which is what the image's
  `nonroot` user is.
- A service with `desired_count = 1` and a deployment policy that stops the
  old task before starting the new one, because a replication slot admits one
  consumer at a time.

## What it costs

Fargate ARM at the smallest size, in us-east-1, at the published on-demand
rates:

| | rate | per month (730 h) |
|---|---|---|
| 0.25 vCPU | $0.03238 per vCPU-hour | $5.91 |
| 0.5 GB | $0.00356 per GB-hour | $1.30 |
| | | **$7.21** |

Plus the 21 GB ephemeral storage (the first 20 GB are free; the extra GB is a
few cents), two Secrets Manager secrets ($0.80), and CloudWatch ingestion for
a log that is quiet on a quiet database. Data transfer to the server is a
judged window at a time, not row content, and is small. If the subnets use a
NAT gateway, its hourly charge is the largest line by far and is yours whether
or not this module exists.

## Operating it

The agent's log is the log group above. `enable_execute_command` is off; there
is no shell in the image to exec into anyway.

The ledger lives on the task's ephemeral storage and is lost when the task is
replaced. That is fine: the record is the server's, and the agent acknowledges
write-ahead log only for windows the server has accepted, so a replaced task
resumes from the slot with nothing lost. What a replacement does cost is the
gap between the old task stopping and the new one attaching, during which the
database retains write-ahead log for the slot.

To upgrade, change `image` and apply. To remove the agent, `terraform destroy`
and then **drop the slot** in the database; an abandoned slot retains
write-ahead log until the disk fills.

## Outputs

`cluster_arn`, `service_name`, `log_group_name`, `execution_role_arn`,
`task_role_arn`.

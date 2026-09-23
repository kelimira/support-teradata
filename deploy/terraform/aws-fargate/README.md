# quell-agent on AWS Fargate: moved

The Terraform module that runs the agent on AWS Fargate now lives in the public
`elastio/elastio-stack` repository:

<https://github.com/elastio/elastio-stack/tree/master/database-monitoring/terraform>

It is published to the Terraform registry as:

```hcl
module "database_monitoring_agent" {
  source = "terraform.cloudsmith.io/public/elastio-database-monitoring-agent/aws"
  # ...
}
```

Its usage, inputs, what it creates and what the subnets must reach are
documented there. The image it runs is published from this repository by
`.github/workflows/release-agent.yml`, to
`public.ecr.aws/elastio/elastio-database-monitoring-agent`.

The module's `terraform test` file, which moved with it, is kept here too under
[`../_moved`](../_moved/README.md) until elastio-stack carries it.

# One quell-agent on AWS Fargate, watching one database.
#
# The agent is a single static binary that needs a network path to the
# database and to the server URL, two secrets, and a small writable directory
# for its ledger. Everything below is the least that gives it those.

locals {
  # ECS names allow letters, digits, hyphens and underscores, up to 255. The
  # product-facing name is passed to the agent untouched as QUELL_AGENT_NAME.
  ecs_name = substr(replace(var.name, "/[^A-Za-z0-9_-]/", "-"), 0, 255)

  # distroless nonroot, and what the Dockerfile's USER resolves to.
  uid = 65532
  gid = 65532

  ledger_dir = "/var/lib/quell"
}

data "aws_region" "current" {}

resource "aws_ecs_cluster" "this" {
  name = local.ecs_name

  setting {
    name  = "containerInsights"
    value = "disabled"
  }

  tags = var.tags
}

resource "aws_cloudwatch_log_group" "this" {
  name              = "/quell/agent/${local.ecs_name}"
  retention_in_days = var.log_retention_days
  tags              = var.tags
}

# The two secrets. They reach the container through the task definition's
# `secrets` block, which the execution role resolves at launch; the values
# never appear in the task definition or in `aws ecs describe-tasks`.

resource "aws_secretsmanager_secret" "api_key" {
  name_prefix = "quell/${local.ecs_name}/api-key-"
  tags        = var.tags
}

resource "aws_secretsmanager_secret_version" "api_key" {
  secret_id     = aws_secretsmanager_secret.api_key.id
  secret_string = var.api_key
}

resource "aws_secretsmanager_secret" "database_url" {
  name_prefix = "quell/${local.ecs_name}/database-url-"
  tags        = var.tags
}

resource "aws_secretsmanager_secret_version" "database_url" {
  secret_id     = aws_secretsmanager_secret.database_url.id
  secret_string = var.database_url
}

# Roles. The execution role is ECS's own: pull the image, read the secrets,
# write logs. The task role is what the process would assume if it called
# AWS, and it never does, so the role exists only because a task definition
# with secrets and a read-only filesystem reads more cleanly with one.

data "aws_iam_policy_document" "ecs_tasks_assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "execution" {
  name_prefix        = "quell-${substr(local.ecs_name, 0, 20)}-exec-"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
  tags               = var.tags
}

resource "aws_iam_role_policy_attachment" "execution" {
  role       = aws_iam_role.execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

data "aws_iam_policy_document" "read_secrets" {
  statement {
    actions = ["secretsmanager:GetSecretValue"]
    resources = [
      aws_secretsmanager_secret.api_key.arn,
      aws_secretsmanager_secret.database_url.arn,
    ]
  }
}

resource "aws_iam_role_policy" "read_secrets" {
  name   = "read-quell-secrets"
  role   = aws_iam_role.execution.id
  policy = data.aws_iam_policy_document.read_secrets.json
}

resource "aws_iam_role" "task" {
  name_prefix        = "quell-${substr(local.ecs_name, 0, 20)}-task-"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
  tags               = var.tags
}

# The task. The smallest Fargate size, on ARM because it is the cheaper of
# the two and the image is published for both. The root filesystem is
# read-only; the ledger directory is a bind mount onto the task's ephemeral
# storage, which Fargate creates writable for the container's uid.

resource "aws_ecs_task_definition" "this" {
  family                   = local.ecs_name
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 256
  memory                   = 512
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.task.arn

  runtime_platform {
    cpu_architecture        = "ARM64"
    operating_system_family = "LINUX"
  }

  ephemeral_storage {
    size_in_gib = 21 # the Fargate minimum
  }

  volume {
    name = "ledger"
  }

  container_definitions = jsonencode([
    {
      name      = "quell-agent"
      image     = var.image
      essential = true
      user      = "${local.uid}:${local.gid}"

      readonlyRootFilesystem = true

      mountPoints = [
        {
          sourceVolume  = "ledger"
          containerPath = local.ledger_dir
          readOnly      = false
        },
      ]

      environment = [
        { name = "QUELL_SERVER_URL", value = var.server_url },
        { name = "QUELL_SLOT", value = var.slot },
        { name = "QUELL_PUBLICATION", value = var.publication },
        { name = "QUELL_AGENT_NAME", value = var.name },
        { name = "QUELL_LEDGER_PATH", value = "${local.ledger_dir}/ledger" },
      ]

      secrets = [
        { name = "QUELL_API_KEY", valueFrom = aws_secretsmanager_secret.api_key.arn },
        { name = "QUELL_DATABASE_URL", valueFrom = aws_secretsmanager_secret.database_url.arn },
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.this.name
          "awslogs-region"        = data.aws_region.current.name
          "awslogs-stream-prefix" = "agent"
        }
      }
    },
  ])

  tags = var.tags
}

# The service. Exactly one task, and never two: a replication slot admits one
# consumer, so a rolling deployment that starts the new task before stopping
# the old one would leave the new task failing to attach until the old one
# exits. Minimum healthy 0 / maximum 100 makes ECS stop the old task first.
# The gap is bounded by the slot: write-ahead log accumulates on the database
# while nobody reads it and is streamed when the new task attaches.

resource "aws_ecs_service" "this" {
  name            = local.ecs_name
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.this.arn
  launch_type     = "FARGATE"
  desired_count   = 1

  deployment_minimum_healthy_percent = 0
  deployment_maximum_percent         = 100

  enable_execute_command = false

  network_configuration {
    subnets          = var.subnet_ids
    security_groups  = var.security_group_ids
    assign_public_ip = var.assign_public_ip
  }

  tags = var.tags
}

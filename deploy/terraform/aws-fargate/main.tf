# One quell-agent on AWS Fargate, watching one database.
#
# The agent is a single static binary that needs a network path to the
# database and to the server URL, three secrets, and a small writable directory
# for its ledger that outlives the task. Everything below is the least that
# gives it those.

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

# The three secrets. They reach the container through the task definition's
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

# The minimiser's hashing key, QUELL_HASH_SECRET. Without it the agent
# generates one and keeps it beside the ledger, so a lost ledger took the key
# with it. Here the key is generated once, by Terraform, and outlives every
# task. It must stay stable for the life of the ledger (see hashSecret in
# internal/agent/run.go): evidence minimised under a different key cannot be
# compared with what the ledger holds, and redelivered transactions would be
# refused as conflicting. So never taint or replace it while a ledger exists.
# 32 random bytes, hex-encoded: 64 characters, the same shape the agent
# generates for itself.

resource "random_id" "hash_secret" {
  byte_length = 32
}

resource "aws_secretsmanager_secret" "hash_secret" {
  name_prefix = "quell/${local.ecs_name}/hash-secret-"
  tags        = var.tags
}

resource "aws_secretsmanager_secret_version" "hash_secret" {
  secret_id     = aws_secretsmanager_secret.hash_secret.id
  secret_string = random_id.hash_secret.hex
}

# Roles. The execution role is ECS's own: pull the image, read the secrets,
# write logs. The task role is what the process would assume if it called
# AWS, and it never does. With a persistent ledger it is also the identity the
# EFS mount helper presents, and carries exactly the permission to mount and
# write the file system through the module's access point.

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
      aws_secretsmanager_secret.hash_secret.arn,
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

# The ledger's storage. The windower's review re-reads a standing finding's
# original window from the ledger to decide whether later activity explains
# it; a ledger that starts empty after a task replacement has lost that
# window, and the finding can then never be explained. Task replacements are
# routine (a deploy, a forced new deployment, a crash, Fargate's own platform
# maintenance), so by default the ledger lives on EFS and survives them.
#
# One mount target per distinct availability zone among the subnets: EFS
# admits one per AZ, and two subnets in the same AZ share it.

data "aws_subnet" "this" {
  for_each = var.persistent_ledger ? toset(var.subnet_ids) : toset([])
  id       = each.value
}

locals {
  # AZ => the subnets in it, and one subnet per AZ for the mount target.
  subnets_by_az        = { for id, s in data.aws_subnet.this : s.availability_zone => id... }
  mount_target_subnets = { for az, ids in local.subnets_by_az : az => sort(ids)[0] }
  vpc_id               = var.persistent_ledger ? data.aws_subnet.this[var.subnet_ids[0]].vpc_id : null
}

resource "aws_efs_file_system" "ledger" {
  count = var.persistent_ledger ? 1 : 0

  creation_token   = "quell-${local.ecs_name}-ledger"
  encrypted        = true
  performance_mode = "generalPurpose"
  throughput_mode  = "bursting"

  tags = merge(var.tags, { Name = "quell-${local.ecs_name}-ledger" })
}

resource "aws_security_group" "efs" {
  count = var.persistent_ledger ? 1 : 0

  name_prefix = "quell-${substr(local.ecs_name, 0, 20)}-efs-"
  description = "NFS to the quell-agent ledger, from the agent's security groups only"
  vpc_id      = local.vpc_id

  tags = var.tags

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_vpc_security_group_ingress_rule" "efs_from_agent" {
  # count, not for_each, so security groups created in the same apply work.
  count = var.persistent_ledger ? length(var.security_group_ids) : 0

  security_group_id            = aws_security_group.efs[0].id
  referenced_security_group_id = var.security_group_ids[count.index]
  ip_protocol                  = "tcp"
  from_port                    = 2049
  to_port                      = 2049
  description                  = "NFS from the quell-agent task"
  tags                         = var.tags
}

resource "aws_efs_mount_target" "ledger" {
  for_each = var.persistent_ledger ? local.mount_target_subnets : {}

  file_system_id  = aws_efs_file_system.ledger[0].id
  subnet_id       = each.value
  security_groups = [aws_security_group.efs[0].id]
}

# The access point pins every client to uid/gid 65532 and roots it at /quell,
# created 0700 for that uid, so the agent sees a private directory it owns
# and nothing else on the file system.

resource "aws_efs_access_point" "ledger" {
  count = var.persistent_ledger ? 1 : 0

  file_system_id = aws_efs_file_system.ledger[0].id

  posix_user {
    uid = local.uid
    gid = local.gid
  }

  root_directory {
    path = "/quell"

    creation_info {
      owner_uid   = local.uid
      owner_gid   = local.gid
      permissions = "0700"
    }
  }

  tags = var.tags
}

data "aws_iam_policy_document" "mount_ledger" {
  count = var.persistent_ledger ? 1 : 0

  statement {
    actions = [
      "elasticfilesystem:ClientMount",
      "elasticfilesystem:ClientWrite",
    ]
    resources = [aws_efs_file_system.ledger[0].arn]

    condition {
      test     = "StringEquals"
      variable = "elasticfilesystem:AccessPointArn"
      values   = [aws_efs_access_point.ledger[0].arn]
    }
  }
}

resource "aws_iam_role_policy" "mount_ledger" {
  count = var.persistent_ledger ? 1 : 0

  name   = "mount-quell-ledger"
  role   = aws_iam_role.task.id
  policy = data.aws_iam_policy_document.mount_ledger[0].json
}

# The task. The smallest Fargate size, on ARM because it is the cheaper of
# the two and the image is published for both. The root filesystem is
# read-only; the ledger directory is the EFS access point above, or, with
# persistent_ledger = false, a bind mount onto the task's ephemeral storage,
# which Fargate creates writable for the container's uid.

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

    dynamic "efs_volume_configuration" {
      for_each = var.persistent_ledger ? [1] : []

      content {
        file_system_id     = aws_efs_file_system.ledger[0].id
        transit_encryption = "ENABLED"

        authorization_config {
          access_point_id = aws_efs_access_point.ledger[0].id
          iam             = "ENABLED"
        }
      }
    }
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
        { name = "QUELL_HASH_SECRET", valueFrom = aws_secretsmanager_secret.hash_secret.arn },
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
#
# With a persistent ledger this is also what keeps the ledger sound. The
# design is one process per ledger with no lease; two tasks writing the same
# EFS ledger during a rolling deployment would corrupt it. Never raise
# deployment_maximum_percent above 100.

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

  # A task cannot mount the ledger before a mount target exists in its AZ.
  depends_on = [aws_efs_mount_target.ledger]
}

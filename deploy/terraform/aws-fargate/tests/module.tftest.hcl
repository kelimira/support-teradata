# Offline checks of what the module plans, with mocked providers: no AWS
# account or credentials needed. Run from this directory with
#   terraform init -backend=false && terraform test

mock_provider "aws" {
  mock_data "aws_subnet" {
    defaults = { availability_zone = "us-east-1a", vpc_id = "vpc-1" }
  }
  mock_data "aws_region" {
    defaults = { name = "us-east-1" }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{}" }
  }
  mock_resource "aws_efs_file_system" {
    defaults = { arn = "arn:aws:elasticfilesystem:us-east-1:123456789012:file-system/fs-1" }
  }
  mock_resource "aws_efs_access_point" {
    defaults = { arn = "arn:aws:elasticfilesystem:us-east-1:123456789012:access-point/fsap-1" }
  }
  mock_resource "aws_secretsmanager_secret" {
    defaults = { arn = "arn:aws:secretsmanager:us-east-1:123456789012:secret:x" }
  }
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/x" }
  }
}
mock_provider "random" {}

variables {
  name               = "orders db"
  server_url         = "https://x"
  api_key            = "k"
  database_url       = "postgres://x"
  subnet_ids         = ["subnet-a", "subnet-b"]
  security_group_ids = ["sg-1", "sg-2"]
}

# Two subnets in one AZ share a mount target; a third in another AZ gets its own.
run "one_mount_target_per_az" {
  command = apply

  variables {
    subnet_ids = ["subnet-a", "subnet-b", "subnet-c"]
  }

  override_data {
    target = data.aws_subnet.this["subnet-c"]
    values = { availability_zone = "us-east-1b", vpc_id = "vpc-1" }
  }

  assert {
    condition     = length(aws_efs_mount_target.ledger) == 2
    error_message = "expected one mount target per distinct AZ"
  }
}

run "same_az_two_subnets" {
  command = apply
  assert {
    condition     = length(aws_efs_mount_target.ledger) == 1
    error_message = "two subnets in one AZ must share a mount target"
  }
  assert {
    condition     = length(aws_vpc_security_group_ingress_rule.efs_from_agent) == 2
    error_message = "one ingress rule per task SG"
  }
  assert {
    condition     = one(aws_ecs_task_definition.this.volume).efs_volume_configuration[0].transit_encryption == "ENABLED"
    error_message = "the ledger volume must be EFS with transit encryption"
  }
  assert {
    condition     = strcontains(aws_ecs_task_definition.this.container_definitions, "QUELL_HASH_SECRET")
    error_message = "QUELL_HASH_SECRET must reach the container"
  }
  assert {
    condition     = aws_ecs_service.this.deployment_maximum_percent == 100 && aws_ecs_service.this.deployment_minimum_healthy_percent == 0
    error_message = "two tasks must never run against one ledger"
  }
}

run "ephemeral" {
  command = apply
  variables {
    persistent_ledger = false
  }
  assert {
    condition     = length(aws_efs_file_system.ledger) == 0 && length(aws_efs_mount_target.ledger) == 0 && length(aws_security_group.efs) == 0
    error_message = "persistent_ledger = false must create no EFS resources"
  }
  assert {
    condition     = length(one(aws_ecs_task_definition.this.volume).efs_volume_configuration) == 0
    error_message = "persistent_ledger = false must keep the ephemeral bind mount"
  }
  assert {
    condition     = output.ledger_file_system_id == null
    error_message = "ledger_file_system_id must be null without EFS"
  }
}

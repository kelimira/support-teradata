output "cluster_arn" {
  description = "ARN of the ECS cluster the agent runs in."
  value       = aws_ecs_cluster.this.arn
}

output "service_name" {
  description = "Name of the ECS service."
  value       = aws_ecs_service.this.name
}

output "log_group_name" {
  description = "CloudWatch log group the agent writes to."
  value       = aws_cloudwatch_log_group.this.name
}

output "execution_role_arn" {
  description = "IAM role ECS uses to pull the image, read the two secrets and write logs."
  value       = aws_iam_role.execution.arn
}

output "task_role_arn" {
  description = "IAM role the running container assumes. The agent has no AWS code, so the role carries no policy."
  value       = aws_iam_role.task.arn
}

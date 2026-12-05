output "asg_names" {
  description = "Names of the worker Auto Scaling groups in fleet order: each fleet's group, then its on-demand twin when it has one."
  value       = local.group_names
  depends_on  = [aws_autoscaling_group.this]
}

output "declared_asg_names" {
  description = "Declared group names for controller IAM, independent of worker creation."
  value       = local.group_names
}

output "worker_fleets" {
  description = "Group membership and applied launch generation for each worker fleet."
  value = {
    for name, template in aws_launch_template.this : name => {
      asg_names = [for group in local.group_names : aws_autoscaling_group.this[group].name if local.groups[group].fleet == name]
      generation = {
        for group in local.group_names : aws_autoscaling_group.this[group].name => {
          id      = template.id
          version = template.latest_version
        } if local.groups[group].fleet == name
      }
    }
  }
}

output "log_group_name" {
  description = "CloudWatch Logs group receiving the worker journals."
  value       = aws_cloudwatch_log_group.worker.name
}

output "permissions_boundary_arn" {
  description = "Permissions boundary ARN of the worker IAM role; null when none is set."
  value       = module.instance_role.permissions_boundary_arn
}

output "role_arn" {
  description = "ARN of the worker IAM role (EC2 instance role, also the role that requests workload identity tokens)."
  value       = module.instance_role.role_arn
}

output "role_name" {
  description = "Name of the worker IAM role."
  value       = module.instance_role.role_name
}

output "issuer_url" {
  description = "Account-wide outbound web identity federation issuer URL; the [identity.providers.aws-workers.oidc] issuer_url."
  value       = one(concat(aws_iam_outbound_web_identity_federation.this[*].issuer_identifier, data.aws_iam_outbound_web_identity_federation.this[*].issuer_identifier))
}

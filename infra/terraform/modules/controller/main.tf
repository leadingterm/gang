data "aws_partition" "this" {}

data "aws_region" "this" {}
locals {
  instance_shape = var.shape == "instance"
  service_shape  = var.shape == "service"
  ecs_enabled    = local.service_shape && var.ecs_migration_phase != "prepare_workers"
  state_device   = "/dev/sdg"
  log_group_name = coalesce(var.logs.group_name, local.service_shape ? "/ecs/${var.name}" : "/gang/${var.name}")
}

moved {
  from = aws_instance.this
  to   = aws_instance.this[0]
}

moved {
  from = aws_ebs_volume.state
  to   = aws_ebs_volume.state[0]
}

moved {
  from = aws_volume_attachment.state
  to   = aws_volume_attachment.state[0]
}

moved {
  from = aws_eip_association.this
  to   = aws_eip_association.this[0]
}

moved {
  from = aws_cloudwatch_metric_alarm.recover
  to   = aws_cloudwatch_metric_alarm.recover[0]
}


data "aws_subnet" "this" {
  count = local.instance_shape ? 1 : 0
  id    = var.subnet_id
}

# Gang's images boot UEFI only, so the controller's instance type must support it. Read at plan time.
data "aws_ec2_instance_type" "this" {
  instance_type = var.instance_type
}

moved {
  from = aws_cloudwatch_log_group.controller[0]
  to   = aws_cloudwatch_log_group.controller
}

resource "aws_cloudwatch_log_group" "controller" {
  name              = local.log_group_name
  retention_in_days = var.logs.retention_days
  tags              = var.tags
}

resource "aws_instance" "this" {
  depends_on             = [module.instance_role]
  count                  = local.instance_shape ? 1 : 0
  ami                    = var.ami_id
  instance_type          = var.instance_type
  subnet_id              = var.subnet_id
  private_ip             = var.private_ip
  vpc_security_group_ids = [var.security_group_id]
  iam_instance_profile   = module.instance_role.instance_profile_name
  monitoring             = true
  user_data = join("\n", concat(
    ["controller ${var.config_parameter_reference} state=${local.state_device}"],
    [for file, parameter in var.secret_parameters : "${file}=${parameter}"],
    ["# gang-log-group=${aws_cloudwatch_log_group.controller.name}"],
  ))
  user_data_replace_on_change = true

  # IMDSv2 only; a hop limit of 1 keeps the metadata service unreachable from containers.
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }

  root_block_device {
    volume_type = "gp3"
    volume_size = var.root_volume_gib
    encrypted   = true
  }

  lifecycle {
    precondition {
      condition     = contains(data.aws_ec2_instance_type.this.boot_modes, "uefi")
      error_message = "Instance type ${var.instance_type} does not support UEFI boot, which Gang's images require."
    }
  }

  tags = merge(var.tags, { Name = var.name })
}

# Controller state (mounted at /var/lib/gang). It survives instance replacement:
# the instance is replaced on AMI or user data change and this volume is
# detached and re-attached to the new instance.
#
# prevent_destroy is deliberate: destroying the module must never silently
# discard controller state. To remove the volume, first remove this lifecycle
# block and snapshot the volume.
resource "aws_ebs_volume" "state" {
  count             = local.instance_shape ? 1 : 0
  availability_zone = data.aws_subnet.this[0].availability_zone
  size              = var.state_volume_gib
  type              = "gp3"
  encrypted         = true

  tags = merge(var.tags, { Name = "${var.name}-state" })

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_volume_attachment" "state" {
  count                          = local.instance_shape ? 1 : 0
  device_name                    = local.state_device
  volume_id                      = aws_ebs_volume.state[0].id
  instance_id                    = aws_instance.this[0].id
  stop_instance_before_detaching = true
}

resource "aws_eip_association" "this" {
  count         = local.instance_shape ? 1 : 0
  allocation_id = var.eip_allocation_id
  instance_id   = aws_instance.this[0].id
}

# Replaces the instance on the underlying host failure reported by EC2 system status checks.
resource "aws_cloudwatch_metric_alarm" "recover" {
  count               = local.instance_shape ? 1 : 0
  alarm_name          = "${var.name}-system-status-recover"
  alarm_description   = "Recover the controller onto healthy hardware when the EC2 system status check fails."
  namespace           = "AWS/EC2"
  metric_name         = "StatusCheckFailed_System"
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 2
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  dimensions          = { InstanceId = aws_instance.this[0].id }
  alarm_actions       = ["arn:${data.aws_partition.this.partition}:automate:${data.aws_region.this.region}:ec2:recover"]

  tags = merge(var.tags, { Name = "${var.name}-system-status-recover" })
}

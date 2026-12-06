locals {
  fleets = { for fleet in var.fleets : fleet.name => fleet }

  on_demand_suffix = "-on-demand"

  # One group per fleet, plus an on-demand twin for each fleet that opts into fallback.
  # Groups are keyed by group name, so a plain fleet keeps its address and state.
  groups = merge(
    { for fleet in var.fleets : fleet.name => {
      fleet          = fleet.name
      role           = "primary"
      capacity       = fleet.capacity
      warm_pool_size = fleet.capacity == "on-demand" ? fleet.warm_pool_size : 0
    } },
    { for fleet in var.fleets : "${fleet.name}${local.on_demand_suffix}" => {
      fleet          = fleet.name
      role           = "on_demand"
      capacity       = "on-demand"
      warm_pool_size = fleet.warm_pool_size
    } if fleet.fallback != null },
  )

  # Group names in fleet order, each fleet's twin directly after its own group.
  group_names = flatten([
    for fleet in var.fleets :
    fleet.fallback == null ? [fleet.name] : [fleet.name, "${fleet.name}${local.on_demand_suffix}"]
  ])

  # Each group, including an on-demand twin, uses only zones offering every fleet type.
  fleet_missing_offerings = {
    for fleet in var.fleets : fleet.name => flatten([
      for type in fleet.instance_types : [
        for zone in keys(var.subnet_ids) : "${type} in ${zone}"
        if !anytrue([
          for index, offered_zone in data.aws_ec2_instance_type_offerings.this[fleet.name].locations :
          offered_zone == zone && data.aws_ec2_instance_type_offerings.this[fleet.name].instance_types[index] == type
        ])
      ]
    ])
  }

  fleet_subnet_ids = {
    for fleet in var.fleets : fleet.name => [
      for zone, subnet_id in var.subnet_ids : subnet_id
      if alltrue([
        for type in fleet.instance_types :
        !contains(local.fleet_missing_offerings[fleet.name], "${type} in ${zone}")
      ])
    ]
  }
}

# Root volume device name comes from the AMI, so the launch template maps the right device.
data "aws_ami" "this" {
  for_each = local.fleets

  filter {
    name   = "image-id"
    values = [each.value.ami_id]
  }
}

# Which worker subnet zones offer which instance types. Read at plan time, so each group spans only zones that can launch its fleet.
data "aws_ec2_instance_type_offerings" "this" {
  for_each = local.fleets

  location_type = "availability-zone"

  filter {
    name   = "location"
    values = keys(var.subnet_ids)
  }

  filter {
    name   = "instance-type"
    values = each.value.instance_types
  }
}

# Gang's images require UEFI and instance-store fleets need Nitro local SSDs. Read type metadata at plan time.
data "aws_ec2_instance_type" "this" {
  for_each = toset(flatten(var.fleets[*].instance_types))

  instance_type = each.key
}

resource "aws_cloudwatch_log_group" "worker" {
  name              = coalesce(var.logs.group_name, "/gang/${var.name_prefix}")
  retention_in_days = var.logs.retention_days
  tags              = var.tags
}

resource "aws_launch_template" "this" {
  depends_on = [module.instance_role]
  for_each   = local.fleets

  name_prefix = "${var.name_prefix}-${each.key}-"
  image_id    = each.value.ami_id
  # Line 1 is "<role> <parameter>" (infra/nixos/gang-config.nix): the role this instance runs and the pinned generation of its worker-read configuration.
  user_data = base64encode("worker ${each.value.config_parameter_reference}\n# gang-log-group=${aws_cloudwatch_log_group.worker.name}")
  tags      = merge(var.tags, { Name = each.value.name })

  update_default_version = true

  iam_instance_profile {
    arn = module.instance_role.instance_profile_arn
  }

  vpc_security_group_ids = [var.security_group_id]

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
    instance_metadata_tags      = "enabled"
  }

  block_device_mappings {
    device_name = data.aws_ami.this[each.key].root_device_name

    ebs {
      volume_size           = each.value.root_volume_gib
      volume_type           = "gp3"
      encrypted             = true
      delete_on_termination = true
    }
  }

  dynamic "block_device_mappings" {
    for_each = each.value.scratch_volume_gib == null ? [] : [each.value.scratch_volume_gib]

    content {
      device_name = "/dev/sdf"

      ebs {
        volume_size           = block_device_mappings.value
        volume_type           = "gp3"
        encrypted             = true
        delete_on_termination = true
      }
    }
  }

  tag_specifications {
    resource_type = "instance"
    tags          = merge(var.tags, { Name = each.value.name })
  }

  tag_specifications {
    resource_type = "volume"
    tags          = merge(var.tags, { Name = each.value.name })
  }

  lifecycle {
    precondition {
      condition     = var.controller_allows_worker_generation
      error_message = "The controller did not converge to the deployed revision; worker launch templates cannot change."
    }

    precondition {
      condition     = alltrue([for type in each.value.instance_types : contains(data.aws_ec2_instance_type.this[type].boot_modes, "uefi")])
      error_message = "Fleet ${each.key}: Gang's images boot UEFI, and these instance types do not support it: ${join(", ", [for type in each.value.instance_types : type if !contains(data.aws_ec2_instance_type.this[type].boot_modes, "uefi")])}."
    }
    precondition {
      condition = each.value.scratch_volume_gib != null || alltrue([
        for type in each.value.instance_types :
        data.aws_ec2_instance_type.this[type].instance_storage_supported &&
        data.aws_ec2_instance_type.this[type].hypervisor == "nitro" &&
        length(data.aws_ec2_instance_type.this[type].instance_disks) > 0 &&
        alltrue([for disk in data.aws_ec2_instance_type.this[type].instance_disks : disk.type == "ssd"])
      ])
      error_message = "Fleet ${each.key}: without scratch_volume_gib every instance type must have Nitro instance-store SSD (NVMe)."
    }
  }
}

resource "aws_autoscaling_group" "this" {
  for_each = local.groups

  name                   = each.key
  min_size               = 0
  max_size               = local.fleets[each.value.fleet].max_instances
  desired_capacity       = 0
  vpc_zone_identifier    = local.fleet_subnet_ids[each.value.fleet]
  capacity_rebalance     = false
  protect_from_scale_in  = true
  suspended_processes    = ["AZRebalance", "Terminate"]
  force_delete_warm_pool = each.value.warm_pool_size > 0

  dynamic "warm_pool" {
    for_each = each.value.warm_pool_size > 0 ? [each.value.warm_pool_size] : []

    content {
      pool_state                  = "Stopped"
      min_size                    = warm_pool.value
      max_group_prepared_capacity = warm_pool.value

      instance_reuse_policy {
        reuse_on_scale_in = false
      }
    }
  }

  mixed_instances_policy {
    instances_distribution {
      on_demand_base_capacity                  = 0
      on_demand_percentage_above_base_capacity = each.value.capacity == "spot" ? 0 : 100
      # Instance type order is on-demand priority; capacity-optimized-prioritized Spot uses it after capacity considerations.
      on_demand_allocation_strategy = "prioritized"
      # Set explicitly so the planned value is known; lowest-price is AWS's default and has no effect for 100% on-demand.
      spot_allocation_strategy = each.value.capacity == "spot" ? local.fleets[each.value.fleet].spot_allocation_strategy : "lowest-price"
    }

    launch_template {
      launch_template_specification {
        launch_template_id = aws_launch_template.this[each.value.fleet].id
        version            = aws_launch_template.this[each.value.fleet].latest_version
      }

      dynamic "override" {
        for_each = local.fleets[each.value.fleet].instance_types

        content {
          instance_type = override.value
        }
      }
    }
  }

  dynamic "tag" {
    for_each = merge(var.tags, { Name = each.key, (var.fleet_tag_key) = each.value.fleet })

    content {
      key                 = tag.key
      value               = tag.value
      propagate_at_launch = true
    }
  }

  # The controller owns desired capacity and the physical maximum; max_instances is
  # the logical bound and supplies only the bootstrap maximum at creation.
  lifecycle {
    ignore_changes = [desired_capacity, max_size]

    precondition {
      condition     = length(local.fleet_subnet_ids[each.value.fleet]) >= local.fleets[each.value.fleet].minimum_availability_zones
      error_message = "Fleet ${each.value.fleet}: minimum ${local.fleets[each.value.fleet].minimum_availability_zones} availability zones required, selected ${length(local.fleet_subnet_ids[each.value.fleet])}; ${length(local.fleet_missing_offerings[each.value.fleet]) > 0 ? "missing type/AZ offerings: ${join(", ", local.fleet_missing_offerings[each.value.fleet])}." : "all supplied zones offer all instance types, but only ${length(var.subnet_ids)} allowed AZs were supplied; add subnets or lower the minimum."}"
    }
  }
}

# Account-wide singleton: enables outbound identity federation for the account when managed here.
resource "aws_iam_outbound_web_identity_federation" "this" {
  count = var.manage_outbound_web_identity_federation ? 1 : 0
}

data "aws_iam_outbound_web_identity_federation" "this" {
  count = var.manage_outbound_web_identity_federation ? 0 : 1
}

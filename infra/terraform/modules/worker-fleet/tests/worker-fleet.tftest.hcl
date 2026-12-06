mock_provider "aws" {
  mock_data "aws_region" {
    defaults = { region = "eu-north-1" }
  }

  mock_data "aws_caller_identity" {
    defaults = { account_id = "000000000000" }
  }

  mock_data "aws_iam_policy_document" {
    defaults = {
      json = "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"s3:ListBucket\",\"Resource\":\"*\"}]}"
    }
  }

  mock_data "aws_iam_outbound_web_identity_federation" {
    defaults = { issuer_identifier = "https://example.invalid" }
  }

  # Every instance type the tests use is offered in both zones unless a run overrides it.
  mock_data "aws_ec2_instance_type_offerings" {
    defaults = {
      instance_types = ["c6id.4xlarge", "c6id.4xlarge", "c7gd.4xlarge", "c7gd.4xlarge", "m6id.4xlarge", "m6id.4xlarge", "m7g.2xlarge", "m7g.2xlarge"]
      locations      = ["eu-north-1a", "eu-north-1b", "eu-north-1a", "eu-north-1b", "eu-north-1a", "eu-north-1b", "eu-north-1a", "eu-north-1b"]
    }
  }

  # Every instance type supports UEFI and Nitro local SSD unless a run overrides it.
  mock_data "aws_ec2_instance_type" {
    defaults = {
      boot_modes                 = ["legacy-bios", "uefi"]
      instance_storage_supported = true
      hypervisor                 = "nitro"
      instance_disks             = [{ count = 1, size = 950, type = "ssd" }]
    }
  }

  mock_resource "aws_iam_instance_profile" {
    defaults = { arn = "arn:aws:iam::000000000000:instance-profile/gang-worker" }
  }

  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::000000000000:role/gang-worker" }
  }

  mock_resource "aws_iam_outbound_web_identity_federation" {
    defaults = { issuer_identifier = "https://example.invalid" }
  }
}

override_data {
  target = data.aws_ami.this
  values = { root_device_name = "/dev/xvda" }
}

variables {
  cache_bucket_arn  = "arn:aws:s3:::gang-cache-example"
  ca_key_arn        = "arn:aws:kms:eu-north-1:000000000000:key/11111111-2222-3333-4444-555555555555"
  security_group_id = "sg-0000000000000000"
  subnet_ids = {
    "eu-north-1a" = "subnet-0000000000000001"
    "eu-north-1b" = "subnet-0000000000000002"
  }
  config_parameter_arns = ["arn:aws:ssm:eu-north-1:000000000000:parameter/gang/gang.toml/generations/*"]
  fleet_tag_key         = "gang-fleet"

  fleets = [
    {
      name                       = "gang-worker-x86-64"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000001"
      config_parameter_reference = "/gang/gang.toml/generations/example:1"
      instance_types             = ["c6id.4xlarge", "c7gd.4xlarge"]
      max_instances              = 8
    },
    {
      name                       = "gang-worker-aarch64"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000002"
      config_parameter_reference = "/gang/gang.toml/generations/example:1"
      instance_types             = ["m7g.2xlarge"]
      max_instances              = 4
      scratch_volume_gib         = 200
    },
  ]
}

run "one_spot_asg_per_fleet" {
  command = plan

  assert {
    condition     = length(aws_autoscaling_group.this) == 2
    error_message = "Expected exactly one Auto Scaling group per fleet."
  }

  assert {
    condition = alltrue([
      for fleet in var.fleets :
      aws_autoscaling_group.this[fleet.name].name == fleet.name
    ])
    error_message = "Each Auto Scaling group must be named exactly fleets[k].name."
  }

  assert {
    condition = alltrue([
      for fleet in var.fleets :
      aws_autoscaling_group.this[fleet.name].min_size == 0
      && aws_autoscaling_group.this[fleet.name].max_size == fleet.max_instances
      && aws_autoscaling_group.this[fleet.name].desired_capacity == 0
    ])
    error_message = "Each fleet must bootstrap at zero with max_instances as its initial physical maximum."
  }

  assert {
    condition     = alltrue([for group in aws_autoscaling_group.this : length(group.instance_refresh) == 0])
    error_message = "Worker launch-template updates must leave retirement to the controller, not start an ASG instance refresh."
  }

  assert {
    condition = alltrue([
      for group in aws_autoscaling_group.this :
      group.protect_from_scale_in && !group.capacity_rebalance && toset(group.suspended_processes) == toset(["AZRebalance", "Terminate"])
    ])
    error_message = "Worker groups must prevent automatic retirement without suspending Launch or HealthCheck."
  }

  assert {
    condition = alltrue([
      for fleet in var.fleets :
      aws_autoscaling_group.this[fleet.name].mixed_instances_policy[0].instances_distribution[0].on_demand_base_capacity == 0
      && aws_autoscaling_group.this[fleet.name].mixed_instances_policy[0].instances_distribution[0].on_demand_percentage_above_base_capacity == 0
      && aws_autoscaling_group.this[fleet.name].mixed_instances_policy[0].instances_distribution[0].spot_allocation_strategy == "price-capacity-optimized"
      if fleet.capacity == "spot"
    ])
    error_message = "Each spot fleet must be spot-only with price-capacity-optimized allocation."
  }

  assert {
    condition = alltrue([
      for fleet in var.fleets :
      length(aws_autoscaling_group.this[fleet.name].mixed_instances_policy[0].launch_template[0].override) == length(fleet.instance_types)
    ])
    error_message = "Each fleet must have exactly one mixed-instances override per instance type."
  }

  assert {
    condition = alltrue([
      for fleet in var.fleets :
      aws_launch_template.this[fleet.name].update_default_version
    ])
    error_message = "Worker launch templates must promote new versions to the default."
  }

  assert {
    condition = alltrue([
      for fleet in var.fleets :
      aws_launch_template.this[fleet.name].metadata_options[0].http_tokens == "required"
      && aws_launch_template.this[fleet.name].metadata_options[0].http_put_response_hop_limit == 1
      && aws_launch_template.this[fleet.name].metadata_options[0].instance_metadata_tags == "enabled"
    ])
    error_message = "Worker instances must require IMDSv2 with a hop limit of 1 and expose instance tags in metadata."
  }

  assert {
    condition = anytrue([
      for tag in aws_autoscaling_group.this["gang-worker-aarch64"].tag :
      tag.key == "gang-fleet" && tag.value == "gang-worker-aarch64" && tag.propagate_at_launch
    ])
    error_message = "Each Auto Scaling group must propagate the gang-fleet tag set to its fleet name at launch."
  }

  assert {
    condition = length([
      for mapping in aws_launch_template.this["gang-worker-x86-64"].block_device_mappings : mapping
      if mapping.device_name == "/dev/sdf"
    ]) == 0
    error_message = "An instance-store fleet without scratch_volume_gib must not get an EBS scratch device."
  }

  assert {
    condition = length([
      for mapping in aws_launch_template.this["gang-worker-aarch64"].block_device_mappings : mapping
      if mapping.device_name == "/dev/sdf" && mapping.ebs[0].volume_size == 200 && mapping.ebs[0].encrypted
    ]) == 1
    error_message = "A fleet with scratch_volume_gib must get one encrypted EBS scratch device at /dev/sdf."
  }

  assert {
    condition = alltrue([
      for fleet in var.fleets :
      length([
        for mapping in aws_launch_template.this[fleet.name].block_device_mappings : mapping
        if mapping.device_name == "/dev/xvda" && mapping.ebs[0].encrypted && mapping.ebs[0].volume_size == 30
      ]) == 1
    ])
    error_message = "Each worker must get an encrypted root volume of the default 30 GiB on the AMI's root device."
  }

  assert {
    condition = alltrue([
      for fleet in var.fleets :
      base64decode(aws_launch_template.this[fleet.name].user_data) == "worker ${fleet.config_parameter_reference}\n# gang-log-group=/gang/gang-worker"
    ])
    error_message = "Worker user data must carry the pinned configuration reference and default log group."
  }

  assert {
    condition     = output.asg_names == [for fleet in var.fleets : fleet.name]
    error_message = "asg_names must list the Auto Scaling groups in fleet order."
  }
}

run "worker_role_reads_cache_and_requests_bounded_identity_tokens_only" {
  command = plan

  assert {
    condition = anytrue([
      for statement in data.aws_iam_policy_document.worker.statement :
      contains(statement.actions, "sts:GetWebIdentityToken")
      && anytrue([
        for condition in statement.condition :
        condition.test == "ForAllValues:StringEquals"
        && condition.variable == "sts:IdentityTokenAudience"
        && toset(condition.values) == toset(["gang"])
      ])
      && anytrue([
        for condition in statement.condition :
        condition.test == "NumericLessThanEquals"
        && condition.variable == "sts:DurationSeconds"
        && toset(condition.values) == toset(["3600"])
      ])
    ])
    error_message = "sts:GetWebIdentityToken must be limited by the audience and duration conditions."
  }

  assert {
    condition = alltrue([
      for statement in data.aws_iam_policy_document.worker.statement :
      alltrue([
        for action in statement.actions :
        !startswith(action, "autoscaling:") && !startswith(action, "iam:") && (!startswith(action, "kms:") || action == "kms:GetPublicKey")
      ])
    ])
    error_message = "The worker role must hold no autoscaling or IAM permissions, and its only KMS permission is kms:GetPublicKey."
  }

  assert {
    condition = !anytrue(flatten([
      for statement in data.aws_iam_policy_document.worker.statement : [
        for action in statement.actions :
        lower(action) == "*" || startswith(lower(action), "cloudwatch:")
        if statement.effect == "Allow"
      ]
    ]))
    error_message = "CloudWatch cache metrics are controller-only; granting them to workers is an overgrant."
  }

  assert {
    condition = anytrue([
      for statement in data.aws_iam_policy_document.worker.statement :
      contains(statement.resources, "arn:aws:s3:::gang-cache-example/*")
      && contains(statement.actions, "s3:GetObject")
      && contains(statement.actions, "s3:PutObject")
    ])
    error_message = "The worker role must read and write objects in the cache bucket."
  }

  assert {
    condition = toset([for statement in data.aws_iam_policy_document.worker.statement : statement.sid]) == toset([
      "CacheObjects",
      "CacheBucket",
      "WorkloadIdentityToken",
      "ReadCaPublicKey",
      "WriteWorkerLogs",
    ])
    error_message = "The worker policy must hold exactly the cache, token, CA public key and log statements; the instance-role module adds SsmCore, ReadConfig and DenyOtherParameters."
  }
}

run "worker_role_reads_only_the_ca_public_key" {
  command = plan

  assert {
    condition = anytrue([
      for statement in data.aws_iam_policy_document.worker.statement :
      statement.sid == "ReadCaPublicKey"
      && toset(statement.actions) == toset(["kms:GetPublicKey"])
      && toset(statement.resources) == toset(["arn:aws:kms:eu-north-1:000000000000:key/11111111-2222-3333-4444-555555555555"])
    ])
    error_message = "The worker role must read the CA public key with kms:GetPublicKey on the CA key only."
  }
}

run "rejects_ebs_only_type_without_scratch_volume" {
  command = plan

  variables {
    fleets = [
      {
        name                       = "gang-worker-aarch64"
        capacity                   = "spot"
        ami_id                     = "ami-0000000000000002"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["m7g.2xlarge"]
        max_instances              = 4
      },
    ]
  }

  override_data {
    target = data.aws_ec2_instance_type.this
    values = {
      boot_modes                 = ["uefi"]
      instance_storage_supported = false
      hypervisor                 = "nitro"
      instance_disks             = []
    }
  }

  expect_failures = [aws_launch_template.this]
}

run "accepts_i8g_local_nvme" {
  command = plan

  variables {
    fleets = [{
      name                       = "gang-worker-aarch64"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000002"
      config_parameter_reference = "/gang/gang.toml/generations/example:1"
      instance_types             = ["i8g.4xlarge"]
      minimum_availability_zones = 1
      max_instances              = 4
    }]
  }

  override_data {
    target = data.aws_ec2_instance_type_offerings.this
    values = {
      instance_types = ["i8g.4xlarge"]
      locations      = ["eu-north-1a"]
    }
  }

  override_data {
    target = data.aws_ec2_instance_type.this
    values = {
      boot_modes                 = ["uefi"]
      instance_storage_supported = true
      hypervisor                 = "nitro"
      instance_disks             = [{ count = 1, size = 950, type = "ssd" }]
    }
  }

  assert {
    condition     = aws_autoscaling_group.this["gang-worker-aarch64"].mixed_instances_policy[0].launch_template[0].override[0].instance_type == "i8g.4xlarge"
    error_message = "i8g with Nitro local SSD must be accepted without an EBS scratch volume."
  }
}

run "accepts_ebs_scratch_without_instance_storage" {
  command = plan

  variables {
    fleets = [{
      name                       = "gang-worker-aarch64"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000002"
      config_parameter_reference = "/gang/gang.toml/generations/example:1"
      instance_types             = ["m7g.2xlarge"]
      max_instances              = 4
      scratch_volume_gib         = 200
    }]
  }

  override_data {
    target = data.aws_ec2_instance_type.this
    values = {
      boot_modes                 = ["uefi"]
      instance_storage_supported = false
      hypervisor                 = "xen"
      instance_disks             = []
    }
  }

  assert {
    condition     = length([for mapping in aws_launch_template.this["gang-worker-aarch64"].block_device_mappings : mapping if mapping.device_name == "/dev/sdf"]) == 1
    error_message = "EBS scratch must bypass local storage requirements."
  }
}

run "rejects_non_nitro_local_storage" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type.this
    values = {
      boot_modes                 = ["uefi"]
      instance_storage_supported = true
      hypervisor                 = "xen"
      instance_disks             = [{ count = 1, size = 950, type = "ssd" }]
    }
  }

  expect_failures = [aws_launch_template.this]
}

run "rejects_hdd_local_storage" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type.this
    values = {
      boot_modes                 = ["uefi"]
      instance_storage_supported = true
      hypervisor                 = "nitro"
      instance_disks             = [{ count = 1, size = 950, type = "ssd" }, { count = 1, size = 950, type = "hdd" }]
    }
  }

  expect_failures = [aws_launch_template.this]
}

run "rejects_empty_local_disk_metadata" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type.this
    values = {
      boot_modes                 = ["uefi"]
      instance_storage_supported = true
      hypervisor                 = "nitro"
      instance_disks             = []
    }
  }

  expect_failures = [aws_launch_template.this]
}

run "prioritized_spot_preserves_override_order_with_fallback" {
  command = plan

  variables {
    fleets = [{
      name                       = "gang-worker-x86-64"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000001"
      config_parameter_reference = "/gang/gang.toml/generations/example:1"
      instance_types             = ["c7gd.4xlarge", "c6id.4xlarge"]
      spot_allocation_strategy   = "capacity-optimized-prioritized"
      max_instances              = 4
      fallback                   = {}
    }]
  }

  assert {
    condition     = aws_autoscaling_group.this["gang-worker-x86-64"].mixed_instances_policy[0].instances_distribution[0].spot_allocation_strategy == "capacity-optimized-prioritized"
    error_message = "The Spot group must use the configured prioritized strategy."
  }

  assert {
    condition = alltrue([
      for name in ["gang-worker-x86-64", "gang-worker-x86-64-on-demand"] :
      [for override in aws_autoscaling_group.this[name].mixed_instances_policy[0].launch_template[0].override : override.instance_type] == ["c7gd.4xlarge", "c6id.4xlarge"]
    ])
    error_message = "The Spot group and on-demand twin must preserve exact instance type order."
  }

  assert {
    condition     = aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].mixed_instances_policy[0].instances_distribution[0].on_demand_percentage_above_base_capacity == 100 && aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].mixed_instances_policy[0].instances_distribution[0].on_demand_allocation_strategy == "prioritized" && aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].mixed_instances_policy[0].instances_distribution[0].spot_allocation_strategy == "lowest-price"
    error_message = "The twin must remain prioritized 100% on-demand with lowest-price Spot strategy."
  }
}

run "rejects_invalid_spot_allocation_strategy" {
  command = plan

  variables {
    fleets = [{
      name                       = "gang-worker-x86-64"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000001"
      config_parameter_reference = "/gang/gang.toml/generations/example:1"
      instance_types             = ["c6id.4xlarge"]
      max_instances              = 4
      spot_allocation_strategy   = "capacity-optimised-prioritized"
    }]
  }

  expect_failures = [var.fleets]
}

run "rejects_bad_asg_name" {
  command = plan

  variables {
    fleets = [
      {
        name                       = "Gang_Worker"
        capacity                   = "spot"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 2
      },
    ]
  }

  expect_failures = [var.fleets]
}

run "rejects_duplicate_fleet_names" {
  command = plan

  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "spot"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 2
      },
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "on-demand"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 2
      },
    ]
  }

  expect_failures = [var.fleets]
}

run "rejects_unknown_capacity" {
  command = plan

  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "reserved"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 2
      },
    ]
  }

  expect_failures = [var.fleets]
}

run "rejects_empty_instance_types" {
  command = plan

  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "spot"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = []
        max_instances              = 2
      },
    ]
  }

  expect_failures = [var.fleets]
}

run "rejects_zero_max_instances" {
  command = plan

  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "spot"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 0
      },
    ]
  }

  expect_failures = [var.fleets]
}

run "on_demand_fleet_buys_only_on_demand_capacity" {
  command = plan

  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "on-demand"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 2
      },
    ]
  }

  assert {
    condition     = aws_autoscaling_group.this["gang-worker-x86-64"].mixed_instances_policy[0].instances_distribution[0].on_demand_percentage_above_base_capacity == 100
    error_message = "An on-demand fleet must buy only on-demand capacity."
  }

  assert {
    condition     = aws_autoscaling_group.this["gang-worker-x86-64"].mixed_instances_policy[0].instances_distribution[0].spot_allocation_strategy == "lowest-price" && !aws_autoscaling_group.this["gang-worker-x86-64"].capacity_rebalance
    error_message = "An on-demand fleet keeps the default allocation strategy and never rebalances."
  }
}


run "rejects_twenty_second_token_lifetime" {
  command = plan

  variables {
    workload_token_max_seconds = 20
  }

  expect_failures = [var.workload_token_max_seconds]
}

run "rejects_fifty_nine_second_token_lifetime" {
  command = plan

  variables {
    workload_token_max_seconds = 59
  }

  expect_failures = [var.workload_token_max_seconds]
}

run "accepts_sixty_second_token_lifetime" {
  command = plan

  variables {
    workload_token_max_seconds = 60
  }
}

run "accepts_one_hour_token_lifetime" {
  command = plan

  variables {
    workload_token_max_seconds = 3600
  }
}

run "rejects_token_lifetime_above_maximum" {
  command = plan

  variables {
    workload_token_max_seconds = 3601
  }

  expect_failures = [var.workload_token_max_seconds]
}

run "rejects_token_lifetime_above_one_hour" {
  command = plan

  variables {
    workload_token_max_seconds = 7200
  }

  expect_failures = [var.workload_token_max_seconds]
}

run "rejects_empty_config_parameter_reference" {
  command = plan

  variables {
    fleets = [{
      name                       = "gang-worker-x86-64"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000001"
      instance_types             = ["c6id.4xlarge"]
      max_instances              = 1
      config_parameter_reference = ""
    }]
  }

  expect_failures = [var.fleets]
}

run "rejects_malformed_ca_key_arn" {
  command = plan

  variables {
    ca_key_arn = "arn:aws:kms:eu-north-1:000000000000:alias/gang-ca"
  }

  expect_failures = [var.ca_key_arn]
}

run "role_defaults_to_the_name_prefix" {
  command = plan

  assert {
    condition     = output.role_name == "gang-worker"
    error_message = "Without iam_name_prefix the role must carry the worker name."
  }
  assert {
    condition     = output.permissions_boundary_arn == null
    error_message = "Without iam_permissions_boundary_arn the role must carry no permissions boundary."
  }
}

run "iam_name_prefix_names_the_role" {
  command = plan

  variables {
    iam_name_prefix = "example-"
  }

  assert {
    condition     = output.role_name == "example-gang-worker"
    error_message = "iam_name_prefix must prefix the role name."
  }
}

run "permissions_boundary_is_set_on_the_role" {
  command = plan

  variables {
    iam_permissions_boundary_arn = "arn:aws:iam::000000000000:policy/example-boundary"
  }

  assert {
    condition     = output.permissions_boundary_arn == "arn:aws:iam::000000000000:policy/example-boundary"
    error_message = "iam_permissions_boundary_arn must be the permissions boundary of the role."
  }
}

run "accepts_an_aws_managed_permissions_boundary" {
  command = plan

  variables {
    iam_permissions_boundary_arn = "arn:aws:iam::aws:policy/PowerUserAccess"
  }

  assert {
    condition     = output.permissions_boundary_arn == "arn:aws:iam::aws:policy/PowerUserAccess"
    error_message = "An AWS-managed policy ARN must be accepted as the permissions boundary."
  }
}

run "on_demand_fleet_keeps_instance_type_order_as_priority" {
  command = plan

  variables {
    fleets = [
      {
        name                       = "gang-worker-ondemand"
        capacity                   = "on-demand"
        ami_id                     = "ami-0000000000000003"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["m6id.4xlarge", "c6id.4xlarge"]
        max_instances              = 2
      },
    ]
  }

  assert {
    condition = [
      for o in aws_autoscaling_group.this["gang-worker-ondemand"].mixed_instances_policy[0].launch_template[0].override : o.instance_type
    ] == ["m6id.4xlarge", "c6id.4xlarge"]
    error_message = "instance_types order is the on-demand priority: overrides must be listed in block order."
  }

  assert {
    condition     = aws_autoscaling_group.this["gang-worker-ondemand"].mixed_instances_policy[0].instances_distribution[0].on_demand_allocation_strategy == "prioritized" && aws_autoscaling_group.this["gang-worker-ondemand"].mixed_instances_policy[0].instances_distribution[0].on_demand_percentage_above_base_capacity == 100
    error_message = "instance_types order is the on-demand priority: an on-demand fleet must use the prioritized allocation strategy with 100% on-demand capacity."
  }

  assert {
    condition     = alltrue([for group in aws_autoscaling_group.this : length(group.instance_refresh) == 0])
    error_message = "On-demand worker rollouts must leave retirement to the controller, not start an ASG instance refresh."
  }
}

run "rejects_duplicate_instance_types" {
  command = plan

  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "spot"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge", "c6id.4xlarge"]
        max_instances              = 2
      },
    ]
  }

  expect_failures = [var.fleets]
}

run "plain_spot_fleet_has_one_unprotected_group_and_no_pool" {
  command = plan
  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "spot"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 2
      },
    ]
  }
  assert {
    condition     = length(aws_autoscaling_group.this) == 1 && output.asg_names == ["gang-worker-x86-64"]
    error_message = "A plain spot fleet must plan exactly one Auto Scaling group named after the fleet."
  }
  assert {
    condition     = length(aws_autoscaling_group.this["gang-worker-x86-64"].warm_pool) == 0 && !aws_autoscaling_group.this["gang-worker-x86-64"].force_delete_warm_pool
    error_message = "A plain spot fleet must plan no warm pool."
  }
}

run "fallback_fleet_plans_spot_group_and_on_demand_twin" {
  command = plan
  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "spot"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge", "m6id.4xlarge"]
        max_instances              = 4
        fallback                   = {}
      },
    ]
  }
  assert {
    condition     = length(aws_autoscaling_group.this) == 2 && output.asg_names == ["gang-worker-x86-64", "gang-worker-x86-64-on-demand"]
    error_message = "A fallback fleet must plan its spot group followed by the on-demand twin."
  }
  assert {
    condition     = aws_autoscaling_group.this["gang-worker-x86-64"].mixed_instances_policy[0].instances_distribution[0].on_demand_percentage_above_base_capacity == 0 && aws_autoscaling_group.this["gang-worker-x86-64"].max_size == 4
    error_message = "The spot group of a fallback fleet must stay spot-only with the logical maximum."
  }
  assert {
    condition     = aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].mixed_instances_policy[0].instances_distribution[0].on_demand_percentage_above_base_capacity == 100 && !aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].capacity_rebalance
    error_message = "The on-demand twin must buy 100% on-demand capacity without rebalancing."
  }
  assert {
    condition     = aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].min_size == 0 && aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].max_size == 4 && aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].mixed_instances_policy[0].instances_distribution[0].on_demand_allocation_strategy == "prioritized"
    error_message = "The on-demand twin must scale from 0 to max_instances with prioritized allocation."
  }
  assert {
    condition = [
      for o in aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].mixed_instances_policy[0].launch_template[0].override : o.instance_type
    ] == ["c6id.4xlarge", "m6id.4xlarge"]
    error_message = "The on-demand twin must use the fleet's instance types in priority order."
  }
  assert {
    condition = alltrue([
      for name in ["gang-worker-x86-64", "gang-worker-x86-64-on-demand"] :
      anytrue([for tag in aws_autoscaling_group.this[name].tag : tag.key == "gang-fleet" && tag.value == "gang-worker-x86-64" && tag.propagate_at_launch])
      && anytrue([for tag in aws_autoscaling_group.this[name].tag : tag.key == "Name" && tag.value == name])
    ])
    error_message = "Both groups of a fallback fleet must carry the gang-fleet tag of the fleet and their own group name."
  }
  assert {
    condition     = aws_autoscaling_group.this["gang-worker-x86-64"].protect_from_scale_in && aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].protect_from_scale_in
    error_message = "Both groups of a fallback fleet must be protected from scale-in."
  }
  assert {
    condition     = alltrue([for group in aws_autoscaling_group.this : length(group.instance_refresh) == 0])
    error_message = "Neither group of a fallback fleet may replace workers through ASG instance refresh."
  }
  assert {
    condition     = length(aws_autoscaling_group.this["gang-worker-x86-64"].warm_pool) == 0 && length(aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].warm_pool) == 0
    error_message = "A fallback fleet without warm_pool_size must plan no warm pool."
  }
}

run "on_demand_fleet_warm_pool_is_stopped_and_reused" {
  command = plan
  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "on-demand"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 6
        warm_pool_size             = 2
      },
    ]
  }
  assert {
    condition     = length(aws_autoscaling_group.this["gang-worker-x86-64"].warm_pool) == 1
    error_message = "An on-demand fleet with warm_pool_size must plan one warm pool on its group."
  }
  assert {
    condition     = aws_autoscaling_group.this["gang-worker-x86-64"].warm_pool[0].pool_state == "Stopped" && aws_autoscaling_group.this["gang-worker-x86-64"].warm_pool[0].min_size == 2 && aws_autoscaling_group.this["gang-worker-x86-64"].warm_pool[0].max_group_prepared_capacity == 2 && !aws_autoscaling_group.this["gang-worker-x86-64"].warm_pool[0].instance_reuse_policy[0].reuse_on_scale_in
    error_message = "The warm pool must hold stopped instances at warm_pool_size without recycling retired instances."
  }
  assert {
    condition     = aws_autoscaling_group.this["gang-worker-x86-64"].force_delete_warm_pool && aws_autoscaling_group.this["gang-worker-x86-64"].protect_from_scale_in
    error_message = "A group with a warm pool must force-delete its pool and be protected from scale-in."
  }
  assert {
    condition     = alltrue([for group in aws_autoscaling_group.this : length(group.instance_refresh) == 0])
    error_message = "Warm-pool worker rollouts must leave retirement to the controller, not start an ASG instance refresh."
  }
}

run "fallback_fleet_warm_pool_sits_on_the_on_demand_twin" {
  command = plan
  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "spot"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 4
        fallback                   = {}
        warm_pool_size             = 1
      },
    ]
  }
  assert {
    condition     = length(aws_autoscaling_group.this["gang-worker-x86-64"].warm_pool) == 0 && !aws_autoscaling_group.this["gang-worker-x86-64"].force_delete_warm_pool
    error_message = "The spot group of a fallback fleet must never carry the warm pool."
  }
  assert {
    condition     = length(aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].warm_pool) == 1 && aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].warm_pool[0].min_size == 1 && aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].force_delete_warm_pool
    error_message = "The on-demand twin must carry the fleet's warm pool."
  }
  assert {
    condition     = alltrue([for group in aws_autoscaling_group.this : length(group.instance_refresh) == 0])
    error_message = "Neither the fallback group nor its warm-pool twin may replace workers through ASG instance refresh."
  }
}

run "warm_pool_size_zero_plans_no_pool" {
  command = plan
  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "on-demand"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 2
        warm_pool_size             = 0
      },
    ]
  }
  assert {
    condition     = length(aws_autoscaling_group.this["gang-worker-x86-64"].warm_pool) == 0 && !aws_autoscaling_group.this["gang-worker-x86-64"].force_delete_warm_pool && aws_autoscaling_group.this["gang-worker-x86-64"].protect_from_scale_in
    error_message = "Disabling a warm pool must not disable worker scale-in protection."
  }
}

run "rejects_warm_pool_on_plain_spot_fleet" {
  command = plan
  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "spot"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 2
        warm_pool_size             = 1
      },
    ]
  }
  expect_failures = [var.fleets]
}

run "rejects_fallback_on_on_demand_fleet" {
  command = plan
  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "on-demand"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 2
        fallback                   = {}
      },
    ]
  }
  expect_failures = [var.fleets]
}

run "rejects_negative_warm_pool_size" {
  command = plan
  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "on-demand"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 2
        warm_pool_size             = -1
      },
    ]
  }
  expect_failures = [var.fleets]
}

run "rejects_fleet_named_like_a_fallback_twin" {
  command = plan
  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "spot"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 2
        fallback                   = {}
      },
      {
        name                       = "gang-worker-x86-64-on-demand"
        capacity                   = "on-demand"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 2
      },
    ]
  }
  expect_failures = [var.fleets]
}

run "fleet_tag_key_names_the_fleet_tag" {
  command = apply

  variables {
    fleet_tag_key = "example-fleet"
  }

  assert {
    condition = anytrue([
      for tag in aws_autoscaling_group.this["gang-worker-aarch64"].tag :
      tag.key == "example-fleet" && tag.value == "gang-worker-aarch64" && tag.propagate_at_launch
    ])
    error_message = "Each Auto Scaling group must propagate the fleet_tag_key tag set to its fleet name at launch."
  }

  assert {
    condition = !anytrue([
      for tag in aws_autoscaling_group.this["gang-worker-aarch64"].tag :
      tag.key == "gang-fleet"
    ])
    error_message = "The default gang-fleet tag key must not be written when fleet_tag_key is set."
  }
}

run "default_manages_the_federation_resource" {
  command = plan

  assert {
    condition     = length(aws_iam_outbound_web_identity_federation.this) == 1 && length(data.aws_iam_outbound_web_identity_federation.this) == 0
    error_message = "By default the module must create the outbound web identity federation resource and read no data source."
  }

  assert {
    condition     = output.issuer_url == "https://example.invalid"
    error_message = "By default issuer_url must be the issuer of the managed federation resource."
  }
}

run "unmanaged_federation_reads_the_account_issuer" {
  command = plan

  variables {
    manage_outbound_web_identity_federation = false
  }

  assert {
    condition     = length(aws_iam_outbound_web_identity_federation.this) == 0 && length(data.aws_iam_outbound_web_identity_federation.this) == 1
    error_message = "With manage_outbound_web_identity_federation false the module must create no federation resource and read the account federation through the data source."
  }

  assert {
    condition     = output.issuer_url == "https://example.invalid"
    error_message = "With manage_outbound_web_identity_federation false issuer_url must be the issuer read from the data source."
  }
}

run "rejects_fleet_name_with_trailing_dash" {
  command = plan

  variables {
    fleets = [{
      name                       = "worker-"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000001"
      config_parameter_reference = "/gang/gang.toml/generations/example:1"
      instance_types             = ["c6id.4xlarge"]
      max_instances              = 1
    }]
  }

  expect_failures = [var.fleets]
}

run "rejects_newline_in_config_parameter_reference" {
  command = plan

  variables {
    fleets = [{
      name                       = "gang-worker-x86-64"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000001"
      instance_types             = ["c6id.4xlarge"]
      max_instances              = 1
      config_parameter_reference = "/gang/gang.toml\nextra:1"
    }]
  }

  expect_failures = [var.fleets]
}

run "groups_span_every_subnet_when_every_zone_offers_their_types" {
  command = plan

  assert {
    condition     = alltrue([for group in aws_autoscaling_group.this : group.vpc_zone_identifier == toset(values(var.subnet_ids))])
    error_message = "With every instance type offered in every zone, each group must span every subnet."
  }

  assert {
    condition = alltrue([
      for fleet in var.fleets :
      data.aws_ec2_instance_type_offerings.this[fleet.name].location_type == "availability-zone" &&
      toset(one([for f in data.aws_ec2_instance_type_offerings.this[fleet.name].filter : f.values if f.name == "location"])) == toset(keys(var.subnet_ids)) &&
      toset(one([for f in data.aws_ec2_instance_type_offerings.this[fleet.name].filter : f.values if f.name == "instance-type"])) == toset(fleet.instance_types)
    ])
    error_message = "Each fleet's offerings lookup must filter by its own instance types and supplied zones."
  }
}

run "common_zones_preserve_all_prioritized_types" {
  command = plan

  variables {
    subnet_ids = {
      "eu-north-1a" = "subnet-a"
      "eu-north-1b" = "subnet-b"
      "eu-north-1c" = "subnet-c"
    }
    fleets = [{
      name                       = "x86"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000001"
      config_parameter_reference = "/gang/gang.toml/generations/example:1"
      instance_types             = ["r6idn.4xlarge", "m6idn.4xlarge", "m8id.4xlarge", "r8id.4xlarge"]
      spot_allocation_strategy   = "capacity-optimized-prioritized"
      max_instances              = 4
      fallback                   = {}
    }]
  }

  override_data {
    target = data.aws_ec2_instance_type_offerings.this
    values = {
      instance_types = ["r6idn.4xlarge", "r6idn.4xlarge", "r6idn.4xlarge", "m6idn.4xlarge", "m6idn.4xlarge", "m6idn.4xlarge", "m8id.4xlarge", "m8id.4xlarge", "r8id.4xlarge", "r8id.4xlarge"]
      locations      = ["eu-north-1a", "eu-north-1b", "eu-north-1c", "eu-north-1a", "eu-north-1b", "eu-north-1c", "eu-north-1a", "eu-north-1c", "eu-north-1a", "eu-north-1c"]
    }
  }

  assert {
    condition     = aws_autoscaling_group.this["x86"].vpc_zone_identifier == toset(["subnet-a", "subnet-c"]) && aws_autoscaling_group.this["x86-on-demand"].vpc_zone_identifier == toset(["subnet-a", "subnet-c"])
    error_message = "Both fleet groups must use only the zones offering every type."
  }

  assert {
    condition = [
      for o in aws_autoscaling_group.this["x86"].mixed_instances_policy[0].launch_template[0].override : o.instance_type
    ] == ["r6idn.4xlarge", "m6idn.4xlarge", "m8id.4xlarge", "r8id.4xlarge"] && aws_autoscaling_group.this["x86"].mixed_instances_policy[0].instances_distribution[0].spot_allocation_strategy == "capacity-optimized-prioritized"
    error_message = "Intersection must preserve every override and its priority order."
  }

  assert {
    condition     = toset(local.fleet_missing_offerings["x86"]) == toset(["m8id.4xlarge in eu-north-1b", "r8id.4xlarge in eu-north-1b"])
    error_message = "The missing offerings must identify each absent type and zone."
  }
}

run "disjoint_arm_offerings_fail_default_minimum" {
  command = plan

  variables {
    fleets = [{
      name                       = "arm"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000002"
      config_parameter_reference = "/gang/gang.toml/generations/example:1"
      instance_types             = ["c7gd.4xlarge", "m7g.2xlarge"]
      max_instances              = 4
    }]
  }

  override_data {
    target = data.aws_ec2_instance_type_offerings.this
    values = {
      instance_types = ["c7gd.4xlarge", "m7g.2xlarge"]
      locations      = ["eu-north-1a", "eu-north-1b"]
    }
  }

  expect_failures = [aws_autoscaling_group.this]
}

run "default_minimum_rejects_one_common_zone" {
  command = plan
  variables {
    fleets = [{
      name                       = "arm"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000002"
      config_parameter_reference = "/gang/gang.toml/generations/example:1"
      instance_types             = ["c7gd.4xlarge", "m7g.2xlarge"]
      max_instances              = 4
    }]
  }
  override_data {
    target = data.aws_ec2_instance_type_offerings.this
    values = {
      instance_types = ["c7gd.4xlarge", "c7gd.4xlarge", "m7g.2xlarge"]
      locations      = ["eu-north-1a", "eu-north-1b", "eu-north-1a"]
    }
  }
  expect_failures = [aws_autoscaling_group.this]
}

run "rejects_too_few_supplied_zones_without_offering_gaps" {
  command = plan

  variables {
    subnet_ids = {
      "eu-north-1a" = "subnet-a"
    }
    fleets = [{
      name                       = "arm"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000002"
      config_parameter_reference = "/gang/gang.toml/generations/example:1"
      instance_types             = ["c7gd.4xlarge", "m7g.2xlarge"]
      max_instances              = 4
      minimum_availability_zones = 2
    }]
  }

  override_data {
    target = data.aws_ec2_instance_type_offerings.this
    values = {
      instance_types = ["c7gd.4xlarge", "m7g.2xlarge"]
      locations      = ["eu-north-1a", "eu-north-1a"]
    }
  }

  expect_failures = [aws_autoscaling_group.this]

  assert {
    condition     = length(local.fleet_missing_offerings["arm"]) == 0
    error_message = "Every fleet type must be offered in the supplied zone."
  }
}

run "rejects_zero_minimum_availability_zones" {
  command = plan
  variables {
    fleets = [{
      name                       = "x86"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000001"
      config_parameter_reference = "/gang/gang.toml/generations/example:1"
      instance_types             = ["c6id.4xlarge"]
      max_instances              = 4
      minimum_availability_zones = 0
    }]
  }
  expect_failures = [var.fleets]
}

run "rejects_fractional_minimum_availability_zones" {
  command = plan
  variables {
    fleets = [{
      name                       = "x86"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000001"
      config_parameter_reference = "/gang/gang.toml/generations/example:1"
      instance_types             = ["c6id.4xlarge"]
      max_instances              = 4
      minimum_availability_zones = 1.5
    }]
  }
  expect_failures = [var.fleets]
}

run "fallback_twin_spans_the_same_zones_as_its_spot_group" {
  command = plan

  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "spot"
        ami_id                     = "ami-0000000000000001"
        config_parameter_reference = "/gang/gang.toml/generations/example:1"
        instance_types             = ["m6id.4xlarge"]
        max_instances              = 4
        minimum_availability_zones = 1
        fallback                   = {}
      },
    ]
  }

  override_data {
    target = data.aws_ec2_instance_type_offerings.this
    values = {
      instance_types = ["m6id.4xlarge"]
      locations      = ["eu-north-1b"]
    }
  }

  assert {
    condition     = aws_autoscaling_group.this["gang-worker-x86-64"].vpc_zone_identifier == toset(["subnet-0000000000000002"]) && aws_autoscaling_group.this["gang-worker-x86-64-on-demand"].vpc_zone_identifier == toset(["subnet-0000000000000002"])
    error_message = "A fallback fleet's spot group and on-demand twin must both span only the zones that offer its instance types."
  }
}

run "rejects_fleet_whose_instance_types_no_zone_offers" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type_offerings.this
    values = {
      instance_types = ["c6id.4xlarge", "c6id.4xlarge", "c7gd.4xlarge", "c7gd.4xlarge"]
      locations      = ["eu-north-1a", "eu-north-1b", "eu-north-1a", "eu-north-1b"]
    }
  }

  expect_failures = [aws_autoscaling_group.this]
}

run "rejects_fleet_instance_type_without_uefi" {
  command = plan

  # override_data overrides every instance of the data source: OpenTofu does not accept a keyed target.
  override_data {
    target = data.aws_ec2_instance_type.this
    values = {
      boot_modes                 = ["legacy-bios"]
      instance_storage_supported = true
      hypervisor                 = "nitro"
      instance_disks             = [{ count = 1, size = 950, type = "ssd" }]
    }
  }

  expect_failures = [aws_launch_template.this]
}

run "rejects_empty_subnet_ids" {
  command = plan

  variables {
    subnet_ids = {}
  }

  expect_failures = [var.subnet_ids]
}

run "rejects_empty_fleets" {
  command = plan

  variables {
    fleets = []
  }

  expect_failures = [var.fleets]
}

run "worker_policy_never_grants_sqs" {
  command = plan

  assert {
    condition = !anytrue(flatten([
      for statement in data.aws_iam_policy_document.worker.statement : [
        for action in statement.actions :
        strcontains(action, "*") || startswith(lower(action), "sqs:")
        if statement.effect == "Allow"
      ]
    ]))
    error_message = "The worker role policy must not grant SQS or wildcard actions."
  }
}

run "rejects_unversioned_config_reference" {
  command = plan
  variables {
    fleets = [{
      name                       = "gang-worker-x86-64"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000001"
      instance_types             = ["c6id.4xlarge"]
      max_instances              = 1
      config_parameter_reference = "/gang/config"
    }]
  }
  expect_failures = [var.fleets]
}

run "rejects_zero_config_version" {
  command = plan
  variables {
    fleets = [{
      name                       = "gang-worker-x86-64"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000001"
      instance_types             = ["c6id.4xlarge"]
      max_instances              = 1
      config_parameter_reference = "/gang/config:0"
    }]
  }
  expect_failures = [var.fleets]
}

run "rejects_empty_config_arns" {
  command = plan
  variables { config_parameter_arns = [] }
  expect_failures = [var.config_parameter_arns]
}

run "rejects_oversized_config_path" {
  command = plan
  variables {
    fleets = [{
      name                       = "gang-worker-x86-64"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000001"
      instance_types             = ["c6id.4xlarge"]
      max_instances              = 1
      config_parameter_reference = "/${join("", [for i in range(1011) : "a"])}:1"
    }]
  }
  expect_failures = [var.fleets]
}

run "rejects_non_numeric_config_version" {
  command = plan
  variables {
    fleets = [{
      name                       = "gang-worker-x86-64"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000001"
      instance_types             = ["c6id.4xlarge"]
      max_instances              = 1
      config_parameter_reference = "/gang/config:latest"
    }]
  }
  expect_failures = [var.fleets]
}

run "accepts_positive_config_version" {
  command = plan
  variables {
    fleets = [{
      name                       = "gang-worker-x86-64"
      capacity                   = "spot"
      ami_id                     = "ami-0000000000000001"
      instance_types             = ["c6id.4xlarge"]
      max_instances              = 1
      config_parameter_reference = "/gang/config:2"
    }]
  }
  assert {
    condition     = alltrue([for fleet in var.fleets : split("\n", base64decode(aws_launch_template.this[fleet.name].user_data))[0] == "worker /gang/config:2"])
    error_message = "Every worker launch template must preserve the positive version selector."
  }
}

run "worker_logs_are_scoped_to_the_managed_group" {
  command = apply

  variables {
    logs = { group_name = "/example/workers", retention_days = 14 }
  }

  override_resource {
    target = aws_cloudwatch_log_group.worker
    values = { arn = "arn:aws:logs:eu-north-1:000000000000:log-group:/example/workers" }
  }

  assert {
    condition     = output.log_group_name == "/example/workers" && aws_cloudwatch_log_group.worker.retention_in_days == 14
    error_message = "The configured log group and retention must be owned by the worker fleet."
  }

  assert {
    condition = alltrue([
      for template in aws_launch_template.this : split("\n", base64decode(template.user_data))[1] == "# gang-log-group=/example/workers"
    ])
    error_message = "Every launch template must forward to the configured group."
  }

  assert {
    condition = length([
      for statement in data.aws_iam_policy_document.worker.statement : statement
      if statement.effect == "Allow"
      && toset(statement.actions) == toset(["logs:CreateLogStream", "logs:PutLogEvents"])
      && toset(statement.resources) == toset(["arn:aws:logs:eu-north-1:000000000000:log-group:/example/workers:log-stream:*"])
    ]) == 1
    error_message = "The worker role may create streams and put events only in the configured group's own streams."
  }
}

run "unsupported_log_retention_fails" {
  command = plan

  variables {
    logs = { retention_days = 2 }
  }

  expect_failures = [var.logs]
}

run "pins_each_fleet_to_its_own_configuration_generation" {
  command = plan

  variables {
    fleets = [
      {
        name                       = "gang-worker-x86-64"
        capacity                   = "spot"
        ami_id                     = "ami-0000000000000001"
        instance_types             = ["c6id.4xlarge"]
        max_instances              = 1
        config_parameter_reference = "/gang/gang.toml/generations/shared-a:1"
      },
      {
        name                       = "gang-worker-aarch64"
        capacity                   = "spot"
        ami_id                     = "ami-0000000000000002"
        instance_types             = ["m7g.2xlarge"]
        max_instances              = 1
        config_parameter_reference = "/gang/gang.toml/generations/shared-b:1"
      },
    ]
  }

  assert {
    condition = alltrue([
      for fleet in var.fleets :
      split("\n", base64decode(aws_launch_template.this[fleet.name].user_data))[0] == "worker ${fleet.config_parameter_reference}"
    ])
    error_message = "Each launch template must boot from its own fleet's pinned configuration generation."
  }
}

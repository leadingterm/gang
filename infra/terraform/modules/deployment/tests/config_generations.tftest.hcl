override_data {
  target = module.controller.data.aws_ec2_instance_type.this
  values = { supported_architectures = ["arm64"], boot_modes = ["uefi"], burstable_performance_supported = true, default_vcpus = 2, memory_size = 8192 }
}

mock_provider "aws" {
  mock_data "aws_ssm_parameter" {
    defaults = { value = "ami-0123456789abcdef0" }
  }
  mock_data "aws_security_group" {
    defaults = { vpc_id = "vpc-0123456789abcdef0" }
  }
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::000000000000:role/gang-ecs-execution" }
  }
  mock_resource "aws_autoscaling_group" {
    defaults = { arn = "arn:aws:autoscaling:eu-north-1:000000000000:autoScalingGroup:00000000-0000-0000-0000-000000000000:autoScalingGroupName/gang-ecs-capacity" }
  }
  mock_resource "aws_ecs_cluster" {
    defaults = { arn = "arn:aws:ecs:eu-north-1:000000000000:cluster/gang-controller" }
  }
  mock_resource "aws_ecs_task_definition" {
    defaults = { arn = "arn:aws:ecs:eu-north-1:000000000000:task-definition/gang-controller:1" }
  }
  mock_resource "aws_ecr_repository" {
    defaults = { arn = "arn:aws:ecr:eu-north-1:000000000000:repository/gang-controller", repository_url = "000000000000.dkr.ecr.eu-north-1.amazonaws.com/gang-controller" }
  }

  mock_data "aws_ami" {
    defaults = { root_device_name = "/dev/xvda" }
  }

  mock_data "aws_network_interface" {
    defaults = { private_ips = ["10.20.1.10"] }
  }

  mock_data "aws_partition" {
    defaults = {
      partition = "aws"
    }
  }

  mock_data "aws_region" {
    defaults = {
      region = "eu-north-1"
    }
  }

  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "000000000000"
    }
  }

  mock_data "aws_availability_zones" {
    defaults = {
      names    = ["az-a", "az-b", "az-c"]
      zone_ids = ["a", "b", "c"]
    }
  }

  mock_data "aws_ec2_instance_type_offerings" {
    defaults = {
      instance_types = ["c6id.4xlarge", "c6id.4xlarge", "c6id.4xlarge", "c7gd.4xlarge", "c7gd.4xlarge", "c7gd.4xlarge"]
      locations      = ["az-a", "az-b", "az-c", "az-a", "az-b", "az-c"]
    }
  }

  # The controller and worker-fleet modules require UEFI-capable instance types.
  mock_data "aws_ec2_instance_type" {
    defaults = {
      boot_modes                 = ["legacy-bios", "uefi"]
      memory_size                = 65536
      supported_architectures    = ["x86_64"]
      instance_storage_supported = true
      hypervisor                 = "nitro"
      instance_disks             = [{ count = 1, size = 950, type = "ssd" }]
    }
  }

  mock_data "aws_iam_policy_document" {
    defaults = {
      json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}"
    }
  }

  mock_resource "aws_kms_key" {
    defaults = {
      arn    = "arn:aws:kms:eu-north-1:000000000000:key/11111111-2222-3333-4444-555555555555"
      key_id = "11111111-2222-3333-4444-555555555555"
    }
  }

  mock_resource "aws_dynamodb_table" {
    defaults = {
      arn = "arn:aws:dynamodb:eu-north-1:000000000000:table/gang-state"
    }
  }

  mock_resource "aws_launch_template" {
    defaults = {
      id = "lt-0123456789abcdef0"
    }
  }

  mock_resource "aws_eip" {
    defaults = {
      public_ip = "203.0.113.10"
    }
  }

  mock_resource "aws_lb" {
    defaults = {
      arn        = "arn:aws:elasticloadbalancing:eu-north-1:000000000000:loadbalancer/net/gang/0000000000000000"
      arn_suffix = "net/gang/0000000000000000"
      dns_name   = "gang-0000000000.elb.eu-north-1.amazonaws.com"
    }
  }

  mock_resource "aws_lb_target_group" {
    defaults = {
      arn = "arn:aws:elasticloadbalancing:eu-north-1:000000000000:targetgroup/gang/0000000000000000"
    }
  }

  mock_resource "aws_acm_certificate" {
    defaults = {
      arn = "arn:aws:acm:eu-north-1:000000000000:certificate/00000000-0000-0000-0000-000000000000"
    }
  }

  mock_resource "aws_iam_outbound_web_identity_federation" {
    defaults = {
      issuer_identifier = "https://issuer.example.com/123456789012"
    }
  }
}

mock_provider "http" {
  mock_data "http" {
    defaults = {
      status_code   = 200
      response_body = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  gang-image-aarch64.raw.zst\naaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  gang-image-x86_64.raw.zst\n"
    }
  }
}

override_data {
  target = data.aws_ami.image["072320588884/x86_64/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]
  values = {
    name             = "gang-x86_64-aaaaaaaaaaaaaaaa"
    boot_mode        = "uefi"
    tags             = { "ec2:SharedTag/ImageSha256" = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "ec2:SharedTag/ActionEnvironment" = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" }
    deprecation_time = ""
  }
}

override_data {
  target = data.aws_ami.image["072320588884/aarch64/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]
  values = {
    name             = "gang-aarch64-aaaaaaaaaaaaaaaa"
    boot_mode        = "uefi"
    tags             = { "ec2:SharedTag/ImageSha256" = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "ec2:SharedTag/ActionEnvironment" = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd" }
    deprecation_time = ""
  }
}

override_resource {
  target = module.network.aws_subnet.private[0]
  values = {
    id = "subnet-00000000000000001"
  }
}

override_resource {
  target = module.network.aws_subnet.private[1]
  values = {
    id = "subnet-00000000000000002"
  }
}


override_resource {
  target = aws_sqs_queue.events
  values = {
    arn = "arn:aws:sqs:eu-north-1:000000000000:gang-events"
    url = "https://sqs.eu-north-1.amazonaws.com/000000000000/gang-events"
    id  = "https://sqs.eu-north-1.amazonaws.com/000000000000/gang-events"
  }
}

override_resource {
  target = aws_sqs_queue.events_dlq
  values = {
    arn = "arn:aws:sqs:eu-north-1:000000000000:gang-events-dlq"
    url = "https://sqs.eu-north-1.amazonaws.com/000000000000/gang-events-dlq"
    id  = "https://sqs.eu-north-1.amazonaws.com/000000000000/gang-events-dlq"
  }
}

override_resource {
  target = aws_cloudwatch_event_rule.spot
  values = {
    arn = "arn:aws:events:eu-north-1:000000000000:rule/gang-spot-events"
  }
}

override_resource {
  target = aws_cloudwatch_event_rule.fleet
  values = {
    arn = "arn:aws:events:eu-north-1:000000000000:rule/gang-fleet-events"
  }
}

override_resource {
  target = module.worker_fleet.module.instance_role.aws_iam_instance_profile.this
  values = {
    arn = "arn:aws:iam::000000000000:instance-profile/gang-worker"
  }
}

override_resource {
  target = module.worker_fleet.module.instance_role.aws_iam_role.this
  values = {
    arn = "arn:aws:iam::000000000000:role/gang-worker"
  }
}

override_resource {
  target = module.controller.module.instance_role.aws_iam_role.this
  values = {
    arn = "arn:aws:iam::000000000000:role/gang-controller"
  }
}

override_resource {
  target = module.controller.module.instance_role.aws_iam_instance_profile.this
  values = {
    arn = "arn:aws:iam::000000000000:instance-profile/gang-controller"
  }
}

override_data {
  target = module.storage.data.aws_iam_policy_document.ca_key
  values = {
    json = "{}"
  }
}

variables {
  release_tag             = "v${regex("(?ms)^\\[workspace\\.package\\]$.*?^version = \"([^\"]+)\"$", file("../../../../Cargo.toml"))[0]}"
  client_token_providers  = ["google", "github-actions"]
  region                  = "eu-north-1"
  cidr_block              = "10.20.0.0/16"
  cache_bucket_name       = "example-gang-cache"
  default_isa             = "x86-64"
  trust_domain            = "example.com"
  database                = { engine = "dynamodb" }
  controller_image_digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  hostname                = "gang.example.com"
  load_balancer           = {}
  network                 = { availability_zone_count = 2 }
  tags                    = { Environment = "test" }
  fleets = [
    {
      name               = "gang-worker-x86-64"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "200GiB"
    },
    {
      name               = "gang-worker-aarch64"
      isa                = "aarch64"
      capacity           = "on-demand"
      instance_types     = ["c7gd.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "200GiB"
    },
  ]
}

run "accepts_maximum_config_name_length" {
  command = plan
  variables { config_parameter_name = "/${join("", [for i in range(916) : "a"])}" }
  assert {
    condition     = length(local.config_parameter_name) == 917
    error_message = "A 917-character namespace must fit the standard partition and eu-north-1 generation ARN budget."
  }
}

run "rejects_config_name_over_arn_budget" {
  command = plan
  variables { config_parameter_name = "/${join("", [for i in range(917) : "a"])}" }
  expect_failures = [terraform_data.input_checks]
}

run "accepts_govcloud_maximum_config_name_length" {
  command = plan
  variables {
    region                = "us-gov-west-1"
    config_parameter_name = "/${join("", [for i in range(906) : "a"])}"
  }
  override_data {
    target = data.aws_partition.this
    values = { partition = "aws-us-gov" }
  }
  assert {
    condition     = length(local.config_parameter_name) == 907
    error_message = "A 907-character namespace must fit the GovCloud generation ARN budget."
  }
}

run "rejects_govcloud_config_name_over_arn_budget" {
  command = plan
  variables {
    region                = "us-gov-west-1"
    config_parameter_name = "/${join("", [for i in range(907) : "a"])}"
  }
  override_data {
    target = data.aws_partition.this
    values = { partition = "aws-us-gov" }
  }
  expect_failures = [terraform_data.input_checks]
}

run "rejects_oversized_config_name" {
  command = plan
  variables { config_parameter_name = "/${join("", [for i in range(962) : "a"])}" }
  expect_failures = [var.config_parameter_name]
}


run "applyA" {
  command = apply
  assert {
    condition     = aws_ssm_parameter.config_generation.value == output.gang_toml && aws_ssm_parameter.config_generation.overwrite == false
    error_message = "The immutable generation must contain the rendered configuration."
  }
  assert {
    condition     = aws_ssm_parameter.config_generation.tags["Environment"] == "test" && aws_ssm_parameter.config_generation.tags["Name"] == "gang-config-generation"
    error_message = "Caller tags must reach the generation with its own Name tag."
  }
  assert {
    condition     = output.config_parameter_reference == "${output.config_parameter_name}:1" && startswith(output.config_parameter_name, "${local.config_parameter_name}/generations/") && local.config_parameter_arns == ["arn:aws:ssm:eu-north-1:000000000000:parameter/gang/gang.toml/generations/*"]
    error_message = "The pinned generation and readable namespace must be exact."
  }
  assert {
    condition     = alltrue([for fleet in var.fleets : local.node_action_environments[fleet.name] == data.aws_ami.image["072320588884/${local.isa_architectures[fleet.isa]}/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"].tags["ec2:SharedTag/ActionEnvironment"]])
    error_message = "Each fleet must use the action identity of its exact owner, architecture and image digest."
  }
  assert {
    condition     = alltrue([for fleet in var.fleets : length(regexall("action_environment = \"${local.node_action_environments[fleet.name]}\"", output.gang_toml)) == 1]) && strcontains(output.gang_toml, "root = \"/etc/gang/action-rootfs\"")
    error_message = "The applied generation must retain each selected AMI's action identity and the action rootfs."
  }
}

run "planUnchanged" {
  command = plan
  assert {
    condition     = aws_ssm_parameter.config_generation.value == output.gang_toml
    error_message = "Unchanged configuration must retain the rendered generation bytes."
  }
}

run "planB" {
  command = plan
  variables { gang_settings = { poll_interval = "3s" } }
}

run "applyB" {
  command = apply
  variables { gang_settings = { poll_interval = "3s" } }
  assert {
    condition     = aws_ssm_parameter.config_generation.value == output.gang_toml && aws_ssm_parameter.config_generation.name == output.config_parameter_name && startswith(output.config_parameter_name, "${local.config_parameter_name}/generations/") && output.config_parameter_reference == "${output.config_parameter_name}:1" && aws_ssm_parameter.config_generation.overwrite == false
    error_message = "B must publish its rendered bytes at an immutable pinned generation."
  }
  assert {
    condition     = local.config_parameter_arns == ["arn:aws:ssm:eu-north-1:000000000000:parameter/gang/gang.toml/generations/*"]
    error_message = "The previous pinned selector must remain covered by the generation IAM grant."
  }
  assert {
    condition     = output.controller_config_digest == sha256(output.gang_toml)
    error_message = "The task configuration digest must cover the current rendered configuration."
  }
}

run "classifiesWorkerReads" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[scaling]\nmax_cordons = 1\nallowed = [\"a\"]\n[worker]\nupload_timeout = \"30s\"\nretained = 1\n"
  }
  assert {
    condition     = !strcontains(local.shared_worker_toml, "[scaling]") && !strcontains(local.shared_worker_toml, "max_cordons") && !strcontains(local.shared_worker_toml, "allowed") && !strcontains(local.shared_worker_toml, "[database")
    error_message = "A controller-only table must stay out of the shared preimage."
  }
  assert {
    condition     = strcontains(local.shared_worker_toml, "[provisioner.aws]") && strcontains(local.shared_worker_toml, "[server]\nca_pin = \"signer\"") && strcontains(local.shared_worker_toml, "\nendpoint = ") && strcontains(local.shared_worker_toml, "[worker]\nupload_timeout = \"30s\"")
    error_message = "Worker-read keys must be hashed under their rendered tables, including a worker table opened by extra_config_toml."
  }
  assert {
    condition     = !strcontains(local.shared_worker_toml, "retained") && !strcontains(local.shared_worker_toml, "poll_interval") && !strcontains(local.shared_worker_toml, "trust_domain") && !strcontains(local.shared_worker_toml, "gang-worker-")
    error_message = "A key absent from config-readers.json, controller keys and fleet blocks must stay out of the shared preimage."
  }
  assert {
    condition     = !strcontains(local.shared_worker_toml, "\n\n") && !strcontains(local.shared_worker_toml, "# Workers trust")
    error_message = "Blank and comment-only lines must never enter the hashed text."
  }
  assert {
    condition     = strcontains(local.fleet_worker_toml[0], "name = \"gang-worker-x86-64\"") && !strcontains(local.fleet_worker_toml[0], "gang-worker-aarch64") && strcontains(local.fleet_worker_toml[0], "capacity = \"spot\"") && !strcontains(local.fleet_worker_toml[0], "max_instances")
    error_message = "Fleet 0 preimage must hold var.fleets[0]'s worker-read lines only."
  }
  assert {
    condition     = strcontains(local.fleet_worker_toml[1], "name = \"gang-worker-aarch64\"") && !strcontains(local.fleet_worker_toml[1], "gang-worker-x86-64") && !strcontains(local.fleet_worker_toml[1], "max_instances")
    error_message = "Fleet ordinal 1 must map to var.fleets[1] so reordering the template cannot desynchronize the preimages."
  }
}

run "digestFormulaIncludesReleaseTag" {
  command = plan
  assert {
    condition     = alltrue([for k, fleet in var.fleets : local.worker_generation_triggers[fleet.name] == sha256(join("\n", [local.module_release_tag, local.shared_worker_toml, local.fleet_worker_toml[k]])) && local.worker_generation_triggers[fleet.name] != sha256(join("\n", [local.shared_worker_toml, local.fleet_worker_toml[k]]))])
    error_message = "Each fleet's worker trigger must equal the digest formula that includes the module release tag."
  }
}

run "rejects_multiline_string" {
  command = plan
  variables {
    extra_config_toml = "[worker]\nnote = \"\"\"\n[scaling]\nmax_cordons = 1\"\"\""
  }
  expect_failures = [terraform_data.input_checks]
}

run "rejects_multiline_literal_string" {
  command = plan
  variables {
    extra_config_toml = "[worker]\nnote = '''\n[scaling]\nmax_cordons = 1'''"
  }
  expect_failures = [terraform_data.input_checks]
}

run "rejects_unclosed_inline_table" {
  command = plan
  variables {
    extra_config_toml = "[identity.providers.dev.oidc]\nrequired_claims = {\n  repository = \"x\" }"
  }
  expect_failures = [terraform_data.input_checks]
}

run "rejects_unclosed_array" {
  command = plan
  variables {
    extra_config_toml = "[roles.operator]\ngrants = [\n  view = \"read\" ]"
  }
  expect_failures = [terraform_data.input_checks]
}

run "rejects_unclosed_array_with_escaped_quote" {
  command = plan
  variables {
    extra_config_toml = "[roles.operator]\ngrants = [\"a\\\"]\", \"b\""
  }
  expect_failures = [terraform_data.input_checks]
}

run "rejects_quoted_segment_with_dot" {
  command = plan
  variables {
    extra_config_toml = "[identity.\"providers.dev\"]\nissuer = \"x\""
  }
  expect_failures = [terraform_data.input_checks]
}

run "rejects_quoted_key_with_space" {
  command = plan
  variables {
    extra_config_toml = "[roles.operator]\n\"my key\" = \"x\""
  }
  expect_failures = [terraform_data.input_checks]
}

run "rejects_unclassifiable_line" {
  command = plan
  variables {
    extra_config_toml = "[roles.operator]\n'quoted' = \"x\""
  }
  expect_failures = [terraform_data.input_checks]
}

run "rejects_fleets_table_in_extra" {
  command = plan
  variables {
    extra_config_toml = "[fleets.options]\ncapacity = \"spot\""
  }
  expect_failures = [terraform_data.input_checks]
}

run "accepts_brackets_inside_strings" {
  command = plan
  variables {
    extra_config_toml = "[roles.operator]\nx = \"a [b\"\ny = 'c ]'\n"
  }
}

run "accepts_realistic_extra_config" {
  command = plan
  variables {
    extra_config_toml = "[identity.providers.developers.oidc]\nissuer = \"https://issuer.example.com\"\naudience = \"gang\"\nrequired_claims = { \"repository\" = \"example/gang\", \"ref_type\" = \"branch\" }\n\n[roles.operator]\ngrants = [\"read\", \"write\"]\n\n[dashboard.main]\nrefresh = \"1m\"\n"
  }
}

run "planCacheAdmission" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[server.cache_admission]\nmax_unary_rpcs = 1024\n"
  }
}

run "applyCacheAdmission" {
  command = apply
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[server.cache_admission]\nmax_unary_rpcs = 1024\n"
  }
  assert {
    condition     = alltrue([for name, ref in output.worker_config_parameter_references : ref != output.config_parameter_reference])
    error_message = "A controller-only change must leave no pin on the newest generation."
  }
}

run "planMaxInstances" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[server.cache_admission]\nmax_unary_rpcs = 1024\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "applyMaxInstances" {
  command = apply
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[server.cache_admission]\nmax_unary_rpcs = 1024\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
  assert {
    condition     = alltrue([for name, ref in output.worker_config_parameter_references : ref != output.config_parameter_reference])
    error_message = "A max_instances change is controller-only: the controller generation moves, worker pins stay on the older generation."
  }
}

run "applyWorkerTable" {
  command = apply
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[worker]\nupload_timeout = \"30s\"\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
  assert {
    condition     = alltrue([for name, ref in output.worker_config_parameter_references : ref == output.config_parameter_reference])
    error_message = "A worker-read table must re-pin every fleet to the new generation."
  }
}

run "planAppendedControllerTable" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[worker]\nupload_timeout = \"30s\"\n\n[server.cache_admission]\nmax_unary_rpcs = 1024\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "planCommentAfterWorkerKey" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[worker]\nupload_timeout = \"30s\"\n# operator note\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "planScheduledWindow" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[worker]\nupload_timeout = \"30s\"\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
        scheduled_minimum  = [{ instances = 1, days = ["mon"], start = "08:00", end = "18:00", time_zone = "UTC" }]
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "planFallback" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[worker]\nupload_timeout = \"30s\"\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
        fallback           = {}
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "planEventsQueueUrl" {
  command = plan
  variables {
    gang_settings      = { poll_interval = "3s" }
    aws_events_enabled = true
    extra_config_toml  = "[worker]\nupload_timeout = \"30s\"\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "planControllerCpuKnob" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s", cpu = { max_reclaimed_cpu_ratio = 3 } }
    extra_config_toml = "[worker]\nupload_timeout = \"30s\"\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "planControllerActionsTable" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[worker]\nupload_timeout = \"30s\"\n[actions.headroom]\nwait = \"45s\"\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "planWorkerCpuKnob" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s", cpu = { headroom_percent = 10 } }
    extra_config_toml = "[worker]\nupload_timeout = \"30s\"\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "planSiblingMemoryTable" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[actions.memory]\nheadroom_percent = 10\n[actions.disk]\n"
  }
  assert {
    condition     = strcontains(local.shared_worker_toml, "[actions.memory]\nheadroom_percent = 10") && !strcontains(local.shared_worker_toml, "[actions.disk]")
    error_message = "A key under a table must be hashed with its own table header."
  }
}

run "planSiblingDiskTable" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[actions.memory]\n[actions.disk]\nheadroom_percent = 10\n"
  }
  assert {
    condition     = strcontains(local.shared_worker_toml, "[actions.disk]\nheadroom_percent = 10") && !strcontains(local.shared_worker_toml, "[actions.memory]")
    error_message = "The same key under a sibling table must hash differently: the header of its own table must come with it."
  }
}

run "planFleetBResources" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[worker]\nupload_timeout = \"30s\"\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
        actions            = { resources = { cpu_count = 2 } }
      },
    ]
  }
  assert {
    condition     = !strcontains(local.fleet_worker_toml[0], "[fleets.actions.resources]") && strcontains(local.fleet_worker_toml[1], "[fleets.actions.resources]") && strcontains(local.fleet_worker_toml[1], "cpu_count = 2")
    error_message = "A fleet table must be hashed only in the fleet block that renders its keys."
  }
}

run "planPresenceInlineKey" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[worker]\nupload_timeout = \"30s\"\n[authentication.workers]\nnone = {}\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "planPresenceSandboxNoop" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[worker]\nupload_timeout = \"30s\"\n[sandbox.noop]\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "planFleetVcpus" {
  command = plan
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[worker]\nupload_timeout = \"30s\"\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 14
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "applyFleetVcpus" {
  command = apply
  variables {
    gang_settings     = { poll_interval = "3s" }
    extra_config_toml = "[worker]\nupload_timeout = \"30s\"\n"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 14
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
  assert {
    condition     = output.worker_config_parameter_references["gang-worker-x86-64"] == output.config_parameter_reference && output.worker_config_parameter_references["gang-worker-aarch64"] != output.config_parameter_reference
    error_message = "A worker-read change to one fleet must re-pin only that fleet."
  }
}

run "planWorkerRead" {
  command = plan
  variables {
    gang_settings       = { poll_interval = "3s" }
    extra_config_toml   = "[worker]\nupload_timeout = \"30s\"\n"
    scratch_mount_point = "/mnt/scratch"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 14
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "applyWorkerRead" {
  command = apply
  variables {
    gang_settings       = { poll_interval = "3s" }
    extra_config_toml   = "[worker]\nupload_timeout = \"30s\"\n"
    scratch_mount_point = "/mnt/scratch"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 14
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
  assert {
    condition     = alltrue([for name, ref in output.worker_config_parameter_references : ref == output.config_parameter_reference])
    error_message = "A shared worker-read change must re-pin every fleet to the new generation."
  }
}

run "applySiblingMemoryTable" {
  command = apply
  variables {
    gang_settings       = { poll_interval = "3s" }
    extra_config_toml   = "[actions.memory]\nheadroom_percent = 10\n[actions.disk]\n"
    scratch_mount_point = "/mnt/scratch"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 14
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "planSiblingSwapped" {
  command = plan
  variables {
    gang_settings       = { poll_interval = "3s" }
    extra_config_toml   = "[actions.memory]\n[actions.disk]\nheadroom_percent = 10\n"
    scratch_mount_point = "/mnt/scratch"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 14
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "applyInlineVfs" {
  command = apply
  variables {
    gang_settings       = { poll_interval = "3s" }
    extra_config_toml   = "[worker]\nupload_timeout = \"30s\"\nvfs = { max_leases = 1024 }\n"
    scratch_mount_point = "/mnt/scratch"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 14
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "planInlineVfsChanged" {
  command = plan
  variables {
    gang_settings       = { poll_interval = "3s" }
    extra_config_toml   = "[worker]\nupload_timeout = \"30s\"\nvfs = { max_leases = 2048 }\n"
    scratch_mount_point = "/mnt/scratch"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 14
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "applyControllerInline" {
  command = apply
  variables {
    gang_settings       = { poll_interval = "3s" }
    extra_config_toml   = "[worker]\nupload_timeout = \"30s\"\nvfs = { max_leases = 1024 }\n[identity.providers.dev.oidc]\nrequired_claims = { repository = \"x\" }\n"
    scratch_mount_point = "/mnt/scratch"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 14
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "planControllerInlineChanged" {
  command = plan
  variables {
    gang_settings       = { poll_interval = "3s" }
    extra_config_toml   = "[worker]\nupload_timeout = \"30s\"\nvfs = { max_leases = 1024 }\n[identity.providers.dev.oidc]\nrequired_claims = { repository = \"y\" }\n"
    scratch_mount_point = "/mnt/scratch"
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 8
        vcpus_per_instance = 14
        disk_per_instance  = "200GiB"
      },
      {
        name               = "gang-worker-aarch64"
        isa                = "aarch64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }
}

run "planRollbackA" {
  command = plan
}

run "applyRollbackA" {
  command = apply
  assert {
    condition     = alltrue([for name, ref in output.worker_config_parameter_references : ref == output.config_parameter_reference])
    error_message = "Rollback must re-pin every fleet to the restored generation."
  }
  assert {
    condition     = alltrue([for fleet in var.fleets : local.node_action_environments[fleet.name] == data.aws_ami.image["072320588884/${local.isa_architectures[fleet.isa]}/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"].tags["ec2:SharedTag/ActionEnvironment"]]) && alltrue([for fleet in var.fleets : length(regexall("action_environment = \"${local.node_action_environments[fleet.name]}\"", output.gang_toml)) == 1]) && strcontains(output.gang_toml, "root = \"/etc/gang/action-rootfs\"")
    error_message = "Rollback must retain each selected AMI's real fleet action identity and the action rootfs."
  }
}

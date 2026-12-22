mock_provider "aws" {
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
      id             = "lt-0123456789abcdef0"
      latest_version = 39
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
  target = data.aws_ami.image
  values = {
    name             = "gang-x86_64-aaaaaaaaaaaaaaaa"
    boot_mode        = "uefi"
    tags             = { "ec2:SharedTag/ImageSha256" = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "ec2:SharedTag/ActionEnvironment" = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" }
    deprecation_time = ""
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
  release_tag              = "v${regex("(?ms)^\\[workspace\\.package\\]$.*?^version = \"([^\"]+)\"$", file("../../../../Cargo.toml"))[0]}"
  client_token_providers   = ["google", "github-actions"]
  region                   = "eu-north-1"
  cidr_block               = "10.20.0.0/16"
  cache_bucket_name        = "example-gang-cache"
  controller_instance_type = "c7i.large"
  default_isa              = "x86-64"
  trust_domain             = "example.com"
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

run "cache_compression_zstd" {
  command = plan
  variables { storage = { cache_compression = "zstd" } }
  assert {
    condition     = strcontains(output.gang_toml, "compression = \"zstd\"")
    error_message = "The configured compression must appear in gang.toml."
  }
}

run "cache_compression_none" {
  command = plan
  variables { storage = { cache_compression = "none" } }
  assert {
    condition     = strcontains(output.gang_toml, "compression = \"none\"")
    error_message = "The explicit none setting must appear in gang.toml."
  }
}

run "cache_compression_default" {
  command = plan
  assert {
    condition     = !strcontains(output.gang_toml, "compression =")
    error_message = "The unset setting must not change gang.toml."
  }
}

run "cache_compression_invalid" {
  command = plan
  variables { storage = { cache_compression = "gzip" } }
  expect_failures = [var.storage]
}

run "single_zone_custom_minimum_is_forwarded" {
  command = plan

  override_data {
    target = module.worker_fleet.data.aws_ec2_instance_type_offerings.this["gang-worker-x86-64"]
    values = {
      instance_types = ["c6id.4xlarge"]
      locations      = ["az-a"]
    }
  }

  variables {
    fleets = [{
      name                       = "gang-worker-x86-64"
      isa                        = "x86-64"
      capacity                   = "spot"
      instance_types             = ["c6id.4xlarge"]
      minimum_availability_zones = 1
      max_instances              = 4
      vcpus_per_instance         = 15
      disk_per_instance          = "200GiB"
    }]
  }

  assert {
    condition     = output.asg_names == ["gang-worker-x86-64"]
    error_message = "A fleet explicitly allowing one zone must plan with its ASG intact."
  }
}

run "rejects_nonpositive_minimum_availability_zones" {
  command = plan

  variables {
    fleets = [{
      name                       = "gang-worker-x86-64"
      isa                        = "x86-64"
      capacity                   = "spot"
      instance_types             = ["c6id.4xlarge"]
      minimum_availability_zones = 0
      max_instances              = 4
      vcpus_per_instance         = 15
      disk_per_instance          = "200GiB"
    }]
  }

  expect_failures = [var.fleets]
}

run "rejects_fractional_minimum_availability_zones" {
  command = plan

  variables {
    fleets = [{
      name                       = "gang-worker-x86-64"
      isa                        = "x86-64"
      capacity                   = "spot"
      instance_types             = ["c6id.4xlarge"]
      minimum_availability_zones = 1.5
      max_instances              = 4
      vcpus_per_instance         = 15
      disk_per_instance          = "200GiB"
    }]
  }

  expect_failures = [var.fleets]
}

run "homogeneous_multi_type_fleets_render_their_types" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type.worker["c6id.4xlarge"]
    values = { boot_modes = ["uefi"], default_vcpus = 16, memory_size = 131072, instance_storage_supported = true, hypervisor = "nitro", instance_disks = [{ count = 1, size = 950, type = "ssd" }] }
  }

  override_data {
    target = data.aws_ec2_instance_type.worker["c7gd.4xlarge"]
    values = { boot_modes = ["uefi"], default_vcpus = 16, memory_size = 131072, instance_storage_supported = true, hypervisor = "nitro", instance_disks = [{ count = 1, size = 950, type = "ssd" }] }
  }

  variables {
    fleets = [
      {
        name               = "first"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge", "c7gd.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
      {
        name               = "second"
        isa                = "x86-64"
        capacity           = "on-demand"
        instance_types     = ["c7gd.4xlarge", "c6id.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }

  assert {
    condition     = length(regexall("memory_per_instance = \"131072MiB\"", output.gang_toml)) == 2
    error_message = "Both fleets must render the nominal EC2 memory their types share."
  }

  assert {
    condition     = strcontains(output.gang_toml, "instance_types = [\"c6id.4xlarge\",\"c7gd.4xlarge\"]") && strcontains(output.gang_toml, "instance_types = [\"c7gd.4xlarge\",\"c6id.4xlarge\"]")
    error_message = "Each fleet must render its instance types so observed capacity is sized per type."
  }
}

run "rejects_a_fleet_mixing_memory_sizes" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type.worker["c6id.4xlarge"]
    values = { boot_modes = ["uefi"], default_vcpus = 16, memory_size = 65536, instance_storage_supported = true, hypervisor = "nitro", instance_disks = [{ count = 1, size = 950, type = "ssd" }] }
  }

  override_data {
    target = data.aws_ec2_instance_type.worker["c7gd.4xlarge"]
    values = { boot_modes = ["uefi"], default_vcpus = 16, memory_size = 131072, instance_storage_supported = true, hypervisor = "nitro", instance_disks = [{ count = 1, size = 950, type = "ssd" }] }
  }

  variables {
    fleets = [{
      name               = "mixed"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge", "c7gd.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "200GiB"
    }]
  }

  expect_failures = [terraform_data.input_checks]
}

run "rejects_a_fleet_mixing_vcpu_counts" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type.worker["c6id.4xlarge"]
    values = { boot_modes = ["uefi"], default_vcpus = 16, memory_size = 131072, instance_storage_supported = true, hypervisor = "nitro", instance_disks = [{ count = 1, size = 950, type = "ssd" }] }
  }

  override_data {
    target = data.aws_ec2_instance_type.worker["c7gd.4xlarge"]
    values = { boot_modes = ["uefi"], default_vcpus = 32, memory_size = 131072, instance_storage_supported = true, hypervisor = "nitro", instance_disks = [{ count = 1, size = 950, type = "ssd" }] }
  }

  variables {
    fleets = [{
      name               = "mixed"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge", "c7gd.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "200GiB"
    }]
  }

  expect_failures = [terraform_data.input_checks]
}

# An r5d.4xlarge-shaped type: two 300 GB NVMe disks, 600 GB of raw scratch, 300 GB (279GiB) of it
# left to actions once the fast CAS takes its default half.
run "rejects_a_type_whose_scratch_cannot_hold_the_fleet_disk" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type.worker["c6id.4xlarge"]
    values = { boot_modes = ["uefi"], default_vcpus = 16, memory_size = 131072, instance_storage_supported = true, hypervisor = "nitro", instance_disks = [{ count = 2, size = 300, type = "ssd" }] }
  }

  variables {
    fleets = [{
      name               = "scratch"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "300GiB"
    }]
  }

  expect_failures = [terraform_data.input_checks]
}

run "accepts_a_fleet_disk_the_scratch_can_hold" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type.worker["c6id.4xlarge"]
    values = { boot_modes = ["uefi"], default_vcpus = 16, memory_size = 131072, instance_storage_supported = true, hypervisor = "nitro", instance_disks = [{ count = 2, size = 300, type = "ssd" }] }
  }

  variables {
    fleets = [{
      name               = "scratch"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "270GiB"
    }]
  }

  assert {
    condition     = strcontains(output.gang_toml, "disk_per_instance = \"270GiB\"")
    error_message = "A fleet disk the type's scratch can hold must plan."
  }
}

# gang-scratch adopts instance-store NVMe whenever a type has it, so an EBS volume on the fleet does
# not make a type's scratch larger, and does not make it smaller either.
run "an_ebs_volume_does_not_hide_an_nvme_type_that_is_too_small" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type.worker["c6id.4xlarge"]
    values = { boot_modes = ["uefi"], default_vcpus = 16, memory_size = 131072, instance_storage_supported = true, hypervisor = "nitro", instance_disks = [{ count = 2, size = 300, type = "ssd" }] }
  }

  variables {
    fleets = [{
      name               = "scratch"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "300GiB"
      scratch_volume_gib = 1000
    }]
  }

  expect_failures = [terraform_data.input_checks]
}

run "an_ebs_volume_too_small_for_the_fleet_does_not_reject_an_nvme_type" {
  command = plan

  variables {
    fleets = [{
      name               = "scratch"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "300GiB"
      scratch_volume_gib = 100
    }]
  }

  assert {
    condition     = strcontains(output.gang_toml, "disk_per_instance = \"300GiB\"")
    error_message = "A type with 950 GB of NVMe holds 300GiB whatever scratch_volume_gib says."
  }
}

run "an_ebs_only_type_uses_the_fleet_volume" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type.worker["c6id.4xlarge"]
    values = { boot_modes = ["uefi"], default_vcpus = 16, memory_size = 131072, instance_storage_supported = false, hypervisor = "nitro", instance_disks = [] }
  }

  variables {
    fleets = [{
      name               = "scratch"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "300GiB"
      scratch_volume_gib = 1000
    }]
  }

  assert {
    condition     = strcontains(output.gang_toml, "disk_per_instance = \"300GiB\"")
    error_message = "A 1000GiB EBS volume less the fast CAS's half holds 300GiB."
  }
}

run "a_dotted_fast_cas_key_is_read_like_a_table_key" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type.worker["c6id.4xlarge"]
    values = { boot_modes = ["uefi"], default_vcpus = 16, memory_size = 131072, instance_storage_supported = true, hypervisor = "nitro", instance_disks = [{ count = 2, size = 300, type = "ssd" }] }
  }

  variables {
    extra_config_toml = "[server.limits]\nfast_cas_percent = 90\n\n[worker]\n# fast_cas_percent = 90\n"
    fleets = [{
      name               = "scratch"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "270GiB"
    }]
  }

  assert {
    condition     = strcontains(output.gang_toml, "disk_per_instance = \"270GiB\"")
    error_message = "A fast_cas_percent in another table or a comment is not the worker's: 50 percent leaves 279GiB, which holds 270GiB."
  }
}

run "a_larger_type_holds_the_same_fleet_disk" {
  command = plan

  variables {
    fleets = [{
      name               = "scratch"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "300GiB"
    }]
  }

  assert {
    condition     = strcontains(output.gang_toml, "disk_per_instance = \"300GiB\"")
    error_message = "One 950 GB disk leaves 442GiB after the fast CAS and must hold 300GiB."
  }
}

run "an_extra_config_fast_cas_share_is_the_one_the_check_uses" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type.worker["c6id.4xlarge"]
    values = { boot_modes = ["uefi"], default_vcpus = 16, memory_size = 131072, instance_storage_supported = true, hypervisor = "nitro", instance_disks = [{ count = 2, size = 300, type = "ssd" }] }
  }

  variables {
    extra_config_toml = "[worker]\nfast_cas_percent = 10\n"
    fleets = [{
      name               = "scratch"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "300GiB"
    }]
  }

  assert {
    condition     = strcontains(output.gang_toml, "fast_cas_percent = 10")
    error_message = "With a 10 percent fast CAS the same type leaves 503GiB and must hold 300GiB."
  }
}

run "direct_endpoint_without_load_balancer" {
  command = plan

  assert {
    condition     = can(regex("(?s)\\[server\\.http2\\][^\\[]*max_connections = 4096\n", output.gang_toml))
    error_message = "The direct endpoint must default to 4096 public listener connections."
  }

  assert {
    condition     = length(module.load_balancer) == 0
    error_message = "The direct endpoint must not create a load balancer."
  }

  assert {
    condition     = !strcontains(output.gang_toml, "endpoint_trust")
    error_message = "The direct endpoint must use the default endpoint trust."
  }

  assert {
    condition     = output.load_balancer_dns_name == null && length(output.certificate_validation_records) == 0
    error_message = "The direct endpoint must not expose load balancer DNS or certificate validation records."
  }

  assert {
    condition     = !strcontains(output.gang_toml, "health_listen")
    error_message = "The direct endpoint must not enable the load balancer health listener."
  }
  assert {
    condition     = !strcontains(output.gang_toml, "standby_routability_delay") && !strcontains(output.gang_toml, "[server.leadership]")
    error_message = "A direct SQLite deployment must use the default zero standby delay."
  }

  assert {
    condition     = !strcontains(output.gang_toml, "[server.proxy_protocol]")
    error_message = "SQLite direct deployments must not enable PROXY."
  }
  assert {
    condition     = !strcontains(output.gang_toml, "[execution.egress]") && !strcontains(output.gang_toml, "[sandbox.bwrap.egress]") && !strcontains(output.gang_toml, "[fleets.actions]") && !strcontains(output.gang_toml, "[fleets.actions.resources]")
    error_message = "Default fleets must deny network and omit action policy and egress tables."
  }
  assert {
    condition     = !strcontains(output.gang_toml, "input_links")
    error_message = "The shared configuration must not render the retired input_links key."
  }
}

run "deployment_exposes_separate_controller_and_worker_log_groups" {
  command = plan

  variables {
    controller_logs = { group_name = "/example/controller" }
    worker_logs     = { group_name = "/example/workers" }
  }

  assert {
    condition     = output.controller_log_group_name == "/example/controller" && output.worker_log_group_name == "/example/workers"
    error_message = "The deployment must route controller and worker logs to their configured groups."
  }
}

run "deployment_rejects_shared_controller_and_worker_log_group" {
  command = plan

  variables {
    controller_logs = { group_name = "/example/both" }
    worker_logs     = { group_name = "/example/both" }
  }

  expect_failures = [output.controller_log_group_name]
}

run "deployment_renders_metric_settings" {
  command = plan

  variables {
    name          = "test-deployment"
    gang_settings = { metrics_interval = "2m" }
  }

  assert {
    condition     = strcontains(output.gang_toml, "[metrics]\nnamespace = \"Gang/test-deployment\"\ninterval = \"2m\"")
    error_message = "The shared Gang config must select this deployment's metric namespace and interval."
  }
}

run "deployment_renders_capacity_mismatch_percent" {
  command = plan

  variables {
    gang_settings = { scaling = { capacity_mismatch_percent = 85 } }
  }

  assert {
    condition     = strcontains(output.gang_toml, "[scaling]\ncapacity_mismatch_percent = 85\n")
    error_message = "The capacity mismatch percentage must render into [scaling]."
  }
}

run "deployment_omits_scaling_by_default" {
  command = plan

  assert {
    condition     = !strcontains(output.gang_toml, "[scaling]")
    error_message = "An unset capacity mismatch percentage must keep gang's default."
  }
}

run "deployment_rejects_capacity_mismatch_percent_out_of_range" {
  command = plan

  variables {
    gang_settings = { scaling = { capacity_mismatch_percent = 101 } }
  }

  expect_failures = [var.gang_settings]
}

run "deployment_rejects_fractional_capacity_mismatch_percent" {
  command = plan

  variables {
    gang_settings = { scaling = { capacity_mismatch_percent = 90.5 } }
  }

  expect_failures = [var.gang_settings]
}

run "deployment_rejects_fractional_metric_interval" {
  command = plan

  variables {
    gang_settings = { metrics_interval = "1500ms" }
  }

  expect_failures = [var.gang_settings]
}

run "deployment_rejects_metric_interval_above_one_hour" {
  command = plan

  variables {
    gang_settings = { metrics_interval = "61m" }
  }

  expect_failures = [var.gang_settings]
}

run "network_grant_requires_egress" {
  command = plan
  variables {
    fleets = [{
      name              = "worker", isa = "x86-64", capacity = "spot"
      instance_types    = ["c6id.4xlarge"]
      max_instances     = 4, vcpus_per_instance = 15
      disk_per_instance = "200GiB"
      actions           = { grants = ["network"] }
    }]
  }
  expect_failures = [terraform_data.input_checks]
}

run "rejects_an_empty_fleet_list" {
  command = plan
  variables {
    fleets = []
  }
  expect_failures = [var.fleets]
}

run "rejects_unknown_capability" {
  command = plan
  variables {
    fleets = [{
      name              = "worker", isa = "x86-64", capacity = "spot"
      instance_types    = ["c6id.4xlarge"]
      max_instances     = 4, vcpus_per_instance = 15
      disk_per_instance = "200GiB"
      actions           = { grants = ["unknown"] }
    }]
  }
  expect_failures = [var.fleets]
}

run "perf_counters_grant_needs_no_egress" {
  command = apply
  variables {
    fleets = [{
      name              = "perf", isa = "x86-64", capacity = "on-demand"
      instance_types    = ["c6id.4xlarge"]
      max_instances     = 2, vcpus_per_instance = 15
      disk_per_instance = "200GiB"
      actions           = { grants = ["perf_counters"] }
    }]
  }
  assert {
    condition     = strcontains(output.gang_toml, "[fleets.actions]\ngrants = [\"perf_counters\"]") && !strcontains(output.gang_toml, "[execution.egress]")
    error_message = "A perf_counters grant renders in the fleet's action table and needs no egress policy."
  }
}

run "rejects_invalid_action_cpu" {
  command = plan
  variables {
    fleets = [{
      name              = "worker", isa = "x86-64", capacity = "spot"
      instance_types    = ["c6id.4xlarge"]
      max_instances     = 4, vcpus_per_instance = 15
      disk_per_instance = "200GiB"
      actions           = { resources = { cpu_count = 0 } }
    }]
  }
  expect_failures = [var.fleets]
}

run "rejects_empty_egress_dns" {
  command = plan
  variables {
    execution_egress = { protected_networks = ["10.0.0.0/8"], dns_servers = [] }
  }
  expect_failures = [var.execution_egress]
}

run "protects_assigned_addresses_with_empty_additional_networks" {
  command = apply
  variables {
    hostname      = "gang.example.com"
    load_balancer = {}
    execution_egress = {
      protected_networks = []
      dns_servers        = ["1.1.1.1"]
      setup_timeout      = "12s"
    }
    fleets = [{
      name              = "worker", isa = "x86-64", capacity = "spot"
      instance_types    = ["c6id.4xlarge"]
      max_instances     = 4, vcpus_per_instance = 15
      disk_per_instance = "200GiB"
      actions           = { grants = ["network"], resources = { cpu_count = 2, memory = "1GiB", disk = "2GiB" } }
    }]
  }
  override_resource {
    target = module.network.aws_vpc.this
    # IPv4 comes from var.cidr_block; only override the computed IPv6 attribute.
    values = { ipv6_cidr_block = "2600:1f00:abcd:1200::/56" }
  }
  assert {
    condition = alltrue([
      contains(local.protected_networks, "10.20.0.0/16"),
      contains(local.protected_networks, "2600:1f00:abcd:1200::/56"),
      contains(local.protected_networks, "${module.network.controller_public_ip}/32"),
      alltrue([for ip in values(module.load_balancer[0].public_static_ips) : contains(local.protected_networks, "${ip}/32")]),
      length(module.load_balancer[0].public_static_ips) == 1,
    ])
    error_message = "Even with no additional networks, protection must include the assigned VPC CIDRs, controller EIP and every public NLB EIP."
  }
  assert {
    condition     = strcontains(output.gang_toml, "[execution.egress]\nprotected_networks = ${jsonencode(local.protected_networks)}") && length(local.protected_networks) > 0 && strcontains(output.gang_toml, "[sandbox.bwrap.egress]")
    error_message = "The rendered egress policy must include the nonempty derived protected networks and helper section."
  }
  assert {
    condition     = strcontains(output.gang_toml, "[fleets.actions]\ngrants = ${jsonencode(sort(tolist(var.fleets[0].actions.grants)))}") && strcontains(output.gang_toml, "[fleets.actions.resources]\ncpu_count = 2\nmemory = \"1GiB\"\ndisk = \"2GiB\"")
    error_message = "The rendered action tables must include the sorted grants and configured resource ceilings."
  }
}

run "network_grant_defaults_additional_networks_to_empty" {
  command = apply
  variables {
    execution_egress = { dns_servers = ["1.1.1.1"] }
    fleets = [{
      name              = "worker", isa = "x86-64", capacity = "spot"
      instance_types    = ["c6id.4xlarge"]
      max_instances     = 4, vcpus_per_instance = 15
      disk_per_instance = "200GiB"
      actions           = { grants = ["network"] }
    }]
  }
  override_resource {
    target = module.network.aws_vpc.this
    values = { ipv6_cidr_block = "2600:1f00:abcd:1200::/56" }
  }
  assert {
    condition     = length(var.execution_egress.protected_networks) == 0 && length(local.protected_networks) > 0 && contains(local.protected_networks, "10.20.0.0/16") && strcontains(output.gang_toml, "[execution.egress]\nprotected_networks = ${jsonencode(local.protected_networks)}")
    error_message = "Omitting additional protected networks must default to an empty operator list while rendering derived address protection."
  }
  assert {
    condition     = strcontains(output.gang_toml, "[fleets.actions]\ngrants = ${jsonencode(sort(tolist(var.fleets[0].actions.grants)))}") && !strcontains(output.gang_toml, "[fleets.actions.resources]")
    error_message = "A grants-only fleet must render sorted grants without an empty resource table."
  }
}

run "resource_ceilings_without_grants_omit_grants_table" {
  command = apply
  variables {
    fleets = [{
      name              = "worker", isa = "x86-64", capacity = "spot"
      instance_types    = ["c6id.4xlarge"]
      max_instances     = 4, vcpus_per_instance = 15
      disk_per_instance = "200GiB"
      actions           = { resources = { cpu_count = 2 } }
    }]
  }
  assert {
    condition     = !strcontains(output.gang_toml, "[fleets.actions]") && strcontains(output.gang_toml, "[fleets.actions.resources]\ncpu_count = 2\n\n[fleets.options]") && !strcontains(output.gang_toml, "[execution.egress]")
    error_message = "A resources-only fleet must render only its configured ceiling table, without empty grants or egress tables."
  }
}

run "load_balancer_fronts_the_public_listener" {
  command = apply

  variables {
    hostname             = "gang.example.com"
    load_balancer        = {}
    client_ingress_cidrs = ["198.51.100.0/24"]
  }

  assert {
    condition     = can(regex("(?s)\\[server\\][^\\[]*\\n[ \\t]*ca_pin[ \\t]*=[ \\t]*\"signer\"", output.gang_toml)) && can(regex("(?s)\\[server\\][^\\[]*\\n[ \\t]*endpoint_trust[ \\t]*=[ \\t]*\"system\"", output.gang_toml))
    error_message = "The load balancer endpoint must use system roots in gang.toml."
  }

  assert {
    condition     = output.endpoint == "https://gang.example.com" && output.load_balancer_dns_name != null
    error_message = "The load balancer must expose its DNS name and the configured public endpoint."
  }

  assert {
    condition     = length(module.load_balancer) == 1 && module.load_balancer[0].security_group_id != null
    error_message = "The load balancer and its security group must be created."
  }

  assert {
    condition     = strcontains(output.gang_toml, "health_listen = \"0.0.0.0:${module.network.health_port}\"") && module.load_balancer[0].health_port == module.network.health_port
    error_message = "The network health port must reach the server listener and load balancer."
  }
  assert {
    condition     = !strcontains(output.gang_toml, "standby_routability_delay") && !strcontains(output.gang_toml, "[server.leadership]")
    error_message = "A load-balanced SQLite deployment must use the default zero standby delay."
  }

  assert {
    condition     = !strcontains(output.gang_toml, "[server.proxy_protocol]")
    error_message = "SQLite load-balanced deployments must not enable PROXY."
  }
}


run "load_balancer_requires_hostname" {
  command = plan

  variables {
    load_balancer = {}
  }

  expect_failures = [
    var.load_balancer,
  ]
}

run "renders_gang_toml_for_every_fleet" {
  command = apply

  assert {
    condition     = can(regex("(?s)name = \"gang-worker-x86-64\"[^\\[]*isa = \"x86-64\"", output.gang_toml)) && can(regex("(?s)name = \"gang-worker-aarch64\"[^\\[]*isa = \"aarch64\"", output.gang_toml))
    error_message = "Each fleet section must carry its isa."
  }

  assert {
    condition     = can(regex("(?s)name = \"gang-worker-x86-64\".*?\\[fleets\\.options\\]\ncapacity = \"spot\"", output.gang_toml)) && can(regex("(?s)name = \"gang-worker-aarch64\".*?\\[fleets\\.options\\]\ncapacity = \"on-demand\"", output.gang_toml))
    error_message = "Each fleet's [fleets.options] must carry its capacity."
  }

  assert {
    condition     = can(regex("(?s)name = \"gang-worker-x86-64\"[^\\[]*sandbox = \"bwrap\"", output.gang_toml)) && can(regex("(?s)name = \"gang-worker-aarch64\"[^\\[]*sandbox = \"bwrap\"", output.gang_toml)) && !strcontains(output.gang_toml, "default_sandbox")
    error_message = "Each fleet must carry its sandbox and gang.toml must not carry a top-level default_sandbox."
  }

  assert {
    condition     = length(regexall("action_environment = \"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc\"", output.gang_toml)) == 2 && strcontains(output.gang_toml, "root = \"/etc/gang/action-rootfs\"") && !strcontains(output.gang_toml, "readonly_bind")
    error_message = "Each fleet must use its selected AMI action environment and the rootfs sandbox."
  }

  assert {
    condition     = can(regex("(?m)^name = \"gang-worker-x86-64\"$", output.gang_toml)) && can(regex("(?m)^name = \"gang-worker-aarch64\"$", output.gang_toml))
    error_message = "Each fleet section must carry the ASG name as its name key."
  }

  assert {
    condition     = can(regex("gang-worker-x86-64(.|\n)*gang-worker-aarch64", output.gang_toml))
    error_message = "gang.toml must list fleets in the declared preference order."
  }

  assert {
    condition     = output.asg_names == ["gang-worker-x86-64", "gang-worker-aarch64"]
    error_message = "The worker-fleet module must create ASGs named after each fleet name."
  }

  assert {
    condition     = strcontains(output.gang_toml, "required_claims = { sub = \"arn:aws:iam::000000000000:role/gang-worker\" }") && strcontains(output.gang_toml, "principal_claim = \"sub\"") && strcontains(output.gang_toml, "[authentication.workers.mtls]\nprovider = \"aws-workers\"\ninstance_identity = \"aws_ec2\"")
    error_message = "The aws-workers OIDC provider must require the worker role ARN as the sub claim."
  }

  assert {
    condition     = !strcontains(output.gang_toml, "[fleets.options.fallback]")
    error_message = "Plain fleets must not render [fleets.options.fallback]."
  }

  assert {
    condition     = can(regex("(?s)name = \"gang-worker-x86-64\"[^\\[]*disk_per_instance = \"200GiB\"", output.gang_toml)) && can(regex("(?s)name = \"gang-worker-aarch64\"[^\\[]*disk_per_instance = \"200GiB\"", output.gang_toml))
    error_message = "Each fleet must carry its disk_per_instance."
  }
}

run "renders_scheduled_minimum" {
  command = apply

  variables {
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 4
        min_instances      = 0
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
        scheduled_minimum = [{
          instances = 1
          days      = ["mon", "tue", "wed", "thu", "fri"]
          start     = "07:55"
          end       = "19:00"
          time_zone = "Europe/Paris"
        }]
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
    condition     = can(regex("(?s)name = \"gang-worker-x86-64\".*\\[\\[fleets\\.scheduled_minimum\\]\\]\ninstances = 1\ndays = \\[\"mon\",\"tue\",\"wed\",\"thu\",\"fri\"\\]\nstart = \"07:55\"\nend = \"19:00\"\ntime_zone = \"Europe/Paris\"\n.*name = \"gang-worker-aarch64\"", output.gang_toml))
    error_message = "The exact scheduled minimum must appear between the first and second fleet names."
  }

  assert {
    condition     = length(split("[[fleets.scheduled_minimum]]", output.gang_toml)) == 2
    error_message = "A fleet without windows must not render a scheduled minimum."
  }
}

run "rejects_scheduled_minimum_at_min_instances" {
  command = plan
  variables {
    fleets = [{
      name              = "gang-worker-x86-64", isa = "x86-64", capacity = "spot"
      instance_types    = ["c6id.4xlarge"]
      max_instances     = 4, min_instances = 1, vcpus_per_instance = 15
      disk_per_instance = "200GiB"
      scheduled_minimum = [{ instances = 1, days = ["mon"], start = "07:55", end = "19:00", time_zone = "Europe/Paris" }]
    }]
  }
  expect_failures = [var.fleets]
}

run "rejects_scheduled_minimum_bad_day" {
  command = plan
  variables {
    fleets = [{
      name              = "gang-worker-x86-64", isa = "x86-64", capacity = "spot"
      instance_types    = ["c6id.4xlarge"]
      max_instances     = 4, min_instances = 0, vcpus_per_instance = 15
      disk_per_instance = "200GiB"
      scheduled_minimum = [{ instances = 1, days = ["monday"], start = "07:55", end = "19:00", time_zone = "Europe/Paris" }]
    }]
  }
  expect_failures = [var.fleets]
}

run "rejects_scheduled_minimum_end_before_start" {
  command = plan
  variables {
    fleets = [{
      name              = "gang-worker-x86-64", isa = "x86-64", capacity = "spot"
      instance_types    = ["c6id.4xlarge"]
      max_instances     = 4, min_instances = 0, vcpus_per_instance = 15
      disk_per_instance = "200GiB"
      scheduled_minimum = [{ instances = 1, days = ["mon"], start = "19:00", end = "08:00", time_zone = "Europe/Paris" }]
    }]
  }
  expect_failures = [var.fleets]
}

run "accepts_scheduled_minimum_until_midnight" {
  command = apply
  variables {
    fleets = [{
      name              = "gang-worker-x86-64", isa = "x86-64", capacity = "spot"
      instance_types    = ["c6id.4xlarge"]
      max_instances     = 4, min_instances = 0, vcpus_per_instance = 15
      disk_per_instance = "200GiB"
      scheduled_minimum = [{ instances = 4, days = ["sat", "sun"], start = "22:00", end = "24:00", time_zone = "UTC" }]
    }]
  }
  assert {
    condition     = strcontains(output.gang_toml, "end = \"24:00\"")
    error_message = "A scheduled minimum may end at midnight."
  }
}

run "rejects_scheduled_minimum_above_max_instances" {
  command = plan
  variables {
    fleets = [{
      name              = "gang-worker-x86-64", isa = "x86-64", capacity = "spot"
      instance_types    = ["c6id.4xlarge"]
      max_instances     = 4, min_instances = 0, vcpus_per_instance = 15
      disk_per_instance = "200GiB"
      scheduled_minimum = [{ instances = 5, days = ["mon"], start = "07:55", end = "19:00", time_zone = "UTC" }]
    }]
  }
  expect_failures = [var.fleets]
}

run "rejects_scheduled_minimum_without_days" {
  command = plan
  variables {
    fleets = [{
      name              = "gang-worker-x86-64", isa = "x86-64", capacity = "spot"
      instance_types    = ["c6id.4xlarge"]
      max_instances     = 4, min_instances = 0, vcpus_per_instance = 15
      disk_per_instance = "200GiB"
      scheduled_minimum = [{ instances = 1, days = [], start = "07:55", end = "19:00", time_zone = "UTC" }]
    }]
  }
  expect_failures = [var.fleets]
}

run "rejects_scheduled_minimum_with_a_repeated_day" {
  command = plan
  variables {
    fleets = [{
      name              = "gang-worker-x86-64", isa = "x86-64", capacity = "spot"
      instance_types    = ["c6id.4xlarge"]
      max_instances     = 4, min_instances = 0, vcpus_per_instance = 15
      disk_per_instance = "200GiB"
      scheduled_minimum = [{ instances = 1, days = ["mon", "mon"], start = "07:55", end = "19:00", time_zone = "UTC" }]
    }]
  }
  expect_failures = [var.fleets]
}

run "renders_default_poll_interval" {
  command = plan

  assert {
    condition     = startswith(output.gang_toml, "poll_interval = \"2s\"\n")
    error_message = "The default top-level poll interval must render as 2s."
  }

}

run "cpu_defaults_allow_extra_config" {
  command = plan

  variables {
    extra_config_toml = "[actions.cpu]\nmax_reclaimed_cpu_ratio = 1\n"
  }

  assert {
    condition     = length(regexall("\\[actions\\.cpu\\]", output.gang_toml)) == 1
    error_message = "The generated defaults must not reopen the extra CPU table."
  }
}

run "cpu_settings_render_only_overrides" {
  command = plan

  variables {
    gang_settings = { cpu = { max_reclaimed_cpu_ratio = 1 } }
  }

  assert {
    condition     = strcontains(output.gang_toml, "[actions.cpu]\nmax_reclaimed_cpu_ratio = 1") && !strcontains(output.gang_toml, "headroom_percent =")
    error_message = "Only specified CPU settings should be rendered."
  }
}

run "cpu_min_reservation_renders_verbatim" {
  command = plan

  variables {
    gang_settings = { cpu = { min_reservation_millicores = 100 } }
  }

  assert {
    condition     = strcontains(output.gang_toml, "[actions.cpu]\nmin_reservation_millicores = 100")
    error_message = "A configured minimum CPU reservation must render in [actions.cpu]."
  }
}

run "rejects_zero_cpu_min_reservation" {
  command = plan

  variables {
    gang_settings = { cpu = { min_reservation_millicores = 0 } }
  }

  expect_failures = [var.gang_settings]
}

run "history_half_life_renders_verbatim" {
  command = plan

  variables {
    gang_settings = { history_half_life = "12h" }
  }

  assert {
    condition     = strcontains(output.gang_toml, "[actions]\nhistory_half_life = \"12h\"")
    error_message = "A configured history half-life must render in [actions]."
  }
}

run "rejects_zero_history_half_life" {
  command = plan

  variables {
    gang_settings = { history_half_life = "0h" }
  }

  expect_failures = [var.gang_settings]
}

run "rejects_subhour_history_half_life" {
  command = plan

  variables {
    gang_settings = { history_half_life = "30m" }
  }

  expect_failures = [var.gang_settings]
}

run "rejects_history_half_life_below_six_hours" {
  command = plan

  variables {
    gang_settings = { history_half_life = "5h" }
  }

  expect_failures = [var.gang_settings]
}

run "accepts_six_hour_history_half_life" {
  command = plan

  variables {
    gang_settings = { history_half_life = "6h" }
  }

  assert {
    condition     = strcontains(output.gang_toml, "[actions]\nhistory_half_life = \"6h\"")
    error_message = "The minimum 6h half-life for the default 7d history_window must be accepted."
  }
}
run "headroom_settings_render_only_overrides" {
  command = plan

  variables {
    gang_settings = { headroom = { overdue_horizon = "90s" } }
  }

  assert {
    condition     = strcontains(output.gang_toml, "[actions.headroom]\noverdue_horizon = \"90s\"") && !strcontains(output.gang_toml, "\nwait =")
    error_message = "A configured overdue horizon must render alone in [actions.headroom]."
  }
}

run "cpu_and_headroom_settings_render_the_checked_in_actions_block" {
  command = plan

  variables {
    gang_settings = {
      cpu = { headroom_percent = 20, max_reclaimed_cpu_ratio = 2 }
      headroom = {
        wait                     = "45s"
        max_backfill_preemptions = 2
        min_backfill_samples     = 8
        backfill_cleanup_grace   = "20s"
        overdue_horizon          = "90s"
      }
    }
  }

  assert {
    condition     = regex("(?s)(\\[actions\\]\\n.*?\\n)\\n\\[", output.gang_toml)[0] == file("${path.module}/tests/actions.gang.toml")
    error_message = "The rendered [actions] block must equal tests/actions.gang.toml, which gang-main loads with gang's own loader."
  }
}

run "headroom_defaults_open_no_table" {
  command = plan

  assert {
    condition     = !strcontains(output.gang_toml, "[actions.headroom]")
    error_message = "Unset headroom settings must leave [actions.headroom] to extra_config_toml."
  }
}

run "rejects_zero_headroom_overdue_horizon" {
  command = plan

  variables {
    gang_settings = { headroom = { overdue_horizon = "0s" } }
  }

  expect_failures = [var.gang_settings]
}

run "rejects_malformed_headroom_overdue_horizon" {
  command = plan

  variables {
    gang_settings = { headroom = { overdue_horizon = "a minute" } }
  }

  expect_failures = [var.gang_settings]
}

run "rejects_zero_headroom_backfill_samples" {
  command = plan

  variables {
    gang_settings = { headroom = { min_backfill_samples = 0 } }
  }

  expect_failures = [var.gang_settings]
}

run "renders_gang_settings_override" {
  command = plan

  variables {
    gang_settings = {
      poll_interval = "3s"
    }
  }

  assert {
    condition     = strcontains(output.gang_toml, "poll_interval = \"3s\"")
    error_message = "gang_settings must override the rendered poll interval."
  }

}

run "pins_ca_to_signer_and_wires_endpoints" {
  command = apply

  assert {
    condition     = can(regex("(?s)\\[server\\][^\\[]*ca_pin = \"signer\"", output.gang_toml))
    error_message = "gang.toml [server] must render ca_pin = \"signer\" so workers pin the signer's public key."
  }

  assert {
    condition     = can(regex("(?s)\\A[^\\[]*\\nendpoint = \"${output.endpoint}\"", output.gang_toml)) && can(regex("(?s)\\A[^\\[]*\\nworker_endpoint = \"${output.worker_endpoint}\"", output.gang_toml))
    error_message = "gang.toml must carry the public and worker endpoints at the top level."
  }

  assert {
    condition     = strcontains(output.worker_endpoint, "ip-10-20-0-10.") && strcontains(output.worker_endpoint, ":9090")
    error_message = "Workers must reach the controller on its private DNS name and the worker port."
  }

  assert {
    condition     = startswith(output.endpoint, "https://") && strcontains(output.endpoint, "ec2-203-0-113-10.")
    error_message = "The endpoint must default to the controller Elastic IP public DNS name over https."
  }
}

run "identity_and_provider_sections" {
  command = apply

  assert {
    condition     = can(regex("(?s)\\[identity\\.providers\\.aws-workers\\.oidc\\][^\\[]*issuer_url = \"${output.issuer_url}\"", output.gang_toml))
    error_message = "The aws-workers OIDC issuer must be the account outbound federation issuer."
  }

  assert {
    condition     = !strcontains(output.gang_toml, "worker_mode") && !strcontains(output.gang_toml, "asg_names")
    error_message = "gang.toml must not carry worker_mode or asg_names; the ASG name is [[fleets]].name."
  }
}

run "separates_extra_config_without_trailing_blank_lines" {
  command = plan

  variables {
    extra_config_toml = "[[server.roles]]\nname = \"administrator\"\n"
  }

  assert {
    condition     = endswith(output.gang_toml, "required_claims = { sub = \"arn:aws:iam::000000000000:role/gang-worker\" }\n\n[[server.roles]]\nname = \"administrator\"\n")
    error_message = "Extra configuration must follow one blank line and end without an extra blank line."
  }
}

run "rejects_default_isa_outside_fleets" {
  command = plan

  variables {
    default_isa = "riscv"
  }

  expect_failures = [
    terraform_data.input_checks,
  ]
}

run "rejects_zero_http2_max_connections" {
  command = plan

  variables {
    http2_max_connections = 0
  }

  expect_failures = [var.http2_max_connections]
}

run "rejects_fractional_http2_max_connections" {
  command = plan

  variables {
    http2_max_connections = 1.5
  }

  expect_failures = [var.http2_max_connections]
}

run "default_http2_transport_memory_budget" {
  command = plan

  assert {
    condition     = can(regex("(?s)\\[server\\.http2\\][^\\[]*transport_memory_budget = \"1GiB\"\n", output.gang_toml))
    error_message = "The default HTTP/2 transport memory budget must render as 1GiB under [server.http2]."
  }
}

run "custom_http2_transport_memory_budget" {
  command = plan

  variables {
    http2_transport_memory_budget = "2GiB"
  }

  assert {
    condition     = can(regex("(?s)\\[server\\.http2\\][^\\[]*transport_memory_budget = \"2GiB\"\n", output.gang_toml))
    error_message = "A custom HTTP/2 transport memory budget must render under [server.http2]."
  }
}

run "rejects_zero_http2_transport_memory_budget" {
  command = plan

  variables {
    http2_transport_memory_budget = "0B"
  }

  expect_failures = [var.http2_transport_memory_budget]
}

run "rejects_spaced_http2_transport_memory_budget" {
  command = plan

  variables {
    http2_transport_memory_budget = "1 GiB"
  }

  expect_failures = [var.http2_transport_memory_budget]
}

run "rejects_unitless_http2_transport_memory_budget" {
  command = plan

  variables {
    http2_transport_memory_budget = "abc"
  }

  expect_failures = [var.http2_transport_memory_budget]
}

run "rejects_bare_top_level_extra_config" {
  command = plan

  variables {
    extra_config_toml = "max_pids = 4096\n"
  }

  expect_failures = [
    var.extra_config_toml,
  ]
}

run "rejects_fleet_isa_outside_pattern" {
  command = plan

  variables {
    default_isa = "X86"
    fleets = [
      {
        name               = "gang-worker-x86"
        isa                = "X86"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }

  expect_failures = [
    var.fleets,
  ]
}

run "rejects_disk_per_instance_without_unit" {
  command = plan

  variables {
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200"
      },
    ]
  }

  expect_failures = [
    var.fleets,
  ]
}

run "publishes_config_parameter" {
  command = apply

  assert {
    condition     = startswith(output.config_parameter_name, "/gang/gang.toml/generations/") && output.config_parameter_name == aws_ssm_parameter.config_generation.name
    error_message = "The active generation must use the default /<name>/gang.toml namespace."
  }

  assert {
    condition     = aws_ssm_parameter.config_generation.value == output.gang_toml
    error_message = "The active generation value must equal the rendered gang.toml."
  }

  assert {
    condition     = aws_ssm_parameter.config_generation.type == "String" && aws_ssm_parameter.config_generation.tier == "Intelligent-Tiering"
    error_message = "The config parameter must be a String in the Intelligent-Tiering tier: it holds no secrets."
  }
}

run "rejects_nat_mode_none" {
  command = plan

  variables {
    nat_mode = "none"
  }

  expect_failures = [
    var.nat_mode,
  ]
}

run "worker_start_failures_alarm_each_fleet_on_an_hourly_sum" {
  command = apply

  assert {
    condition = alltrue([
      for fleet, alarm in aws_cloudwatch_metric_alarm.worker_start_failures :
      alarm.metric_name == "gang.control.fleet.start_failures" &&
      alarm.statistic == "Sum" && alarm.period == 3600 && alarm.threshold == 3 &&
      alarm.treat_missing_data == "notBreaching" &&
      jsonencode(alarm.dimensions) == jsonencode({ fleet = fleet }) &&
      output.worker_start_failure_alarms[fleet].name == "gang-${fleet}-worker-start-failures"
    ]) && length(output.worker_start_failure_alarms) == length(var.fleets)
    error_message = "Every fleet must alarm on three or more start failures in an hour."
  }
}

run "worker_startup_hold_alarms_each_fleet_while_it_is_held" {
  command = apply

  assert {
    condition = alltrue([
      for fleet, alarm in aws_cloudwatch_metric_alarm.worker_startup_hold :
      alarm.metric_name == "gang.control.fleet.startup_strikes" &&
      alarm.statistic == "Maximum" && alarm.threshold == 2 &&
      alarm.treat_missing_data == "notBreaching" &&
      jsonencode(alarm.dimensions) == jsonencode({ fleet = fleet })
    ]) && length(aws_cloudwatch_metric_alarm.worker_startup_hold) == length(var.fleets)
    error_message = "Every fleet must alarm while its strikes are two or more."
  }
}

run "iam_inputs_default_to_unprefixed_unbounded_roles" {
  command = apply

  assert {
    condition     = module.controller.role_name == "gang-controller" && module.worker_fleet.role_name == "gang-worker"
    error_message = "Without iam_name_prefix the roles must carry the default names."
  }
  assert {
    condition     = module.controller.permissions_boundary_arn == null && module.worker_fleet.permissions_boundary_arn == null
    error_message = "Without iam_permissions_boundary_arn no role may carry a permissions boundary."
  }
}

run "iam_inputs_reach_both_roles" {
  command = apply

  variables {
    iam_name_prefix              = "example-"
    iam_permissions_boundary_arn = "arn:aws:iam::000000000000:policy/example-boundary"
  }

  assert {
    condition     = module.controller.role_name == "example-gang-controller" && module.worker_fleet.role_name == "example-gang-worker"
    error_message = "iam_name_prefix must prefix the controller and worker role names."
  }
  assert {
    condition     = module.controller.permissions_boundary_arn == "arn:aws:iam::000000000000:policy/example-boundary" && module.worker_fleet.permissions_boundary_arn == "arn:aws:iam::000000000000:policy/example-boundary"
    error_message = "iam_permissions_boundary_arn must be the permissions boundary of both roles."
  }
}

run "rejects_empty_client_token_providers" {
  command = plan

  variables {
    client_token_providers = []
  }

  expect_failures = [
    var.client_token_providers,
  ]
}

run "rejects_reserved_fleet_tag_key" {
  command = plan

  variables {
    fleet_tag_key = "_index"
  }

  expect_failures = [
    var.fleet_tag_key,
  ]
}

run "fallback_fleet_gets_an_on_demand_twin" {
  command = apply

  variables {
    aws_events_enabled = true
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 4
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
        warm_pool_size     = 2
      },
    ]
  }

  assert {
    condition     = output.asg_names == ["gang-worker-x86-64", "gang-worker-x86-64-on-demand", "gang-worker-aarch64"]
    error_message = "A fallback fleet's on-demand twin must follow its spot group in asg_names, which the controller receives as its worker fleet names."
  }

  assert {
    condition = (
      output.worker_fleets["gang-worker-x86-64"].asg_names == ["gang-worker-x86-64", "gang-worker-x86-64-on-demand"] &&
      jsonencode(output.worker_fleets["gang-worker-x86-64"].generation) == jsonencode({
        gang-worker-x86-64           = { id = "lt-0123456789abcdef0", version = 39 }
        gang-worker-x86-64-on-demand = { id = "lt-0123456789abcdef0", version = 39 }
      }) &&
      jsonencode(output.worker_fleets["gang-worker-aarch64"].generation) == jsonencode({
        gang-worker-aarch64 = { id = "lt-0123456789abcdef0", version = 39 }
      })
    )
    error_message = "The verifier must bind each fleet to the launch-template ID and version of each provider group."
  }

  assert {
    condition = alltrue([
      for reason in ["drain_stalled", "unbound_worker", "removal_stalled", "rollout_deadline", "surge_disabled"] :
      output.worker_rollout_alarms["gang-worker-x86-64/${reason}"].name == "gang-gang-worker-x86-64-worker-rollout-${reason}" &&
      aws_cloudwatch_metric_alarm.worker_rollout["gang-worker-x86-64/${reason}"].dimensions.reason == reason
    ])
    error_message = "Each rollout failure reason needs its own routable alarm."
  }

  assert {
    condition = alltrue([
      for fleet in ["gang-worker-x86-64", "gang-worker-aarch64"] :
      output.worker_rollout_alarms["${fleet}/generation_unknown"].name == "gang-${fleet}-worker-rollout-generation_unknown" &&
      output.worker_rollout_alarms["${fleet}/generation_unknown"].arn == aws_cloudwatch_metric_alarm.worker_rollout_generation[fleet].arn &&
      aws_cloudwatch_metric_alarm.worker_rollout_generation[fleet].metric_name == "gang.control.worker.rollout_generation_known" &&
      jsonencode(aws_cloudwatch_metric_alarm.worker_rollout_generation[fleet].dimensions) == jsonencode({ fleet = fleet }) &&
      aws_cloudwatch_metric_alarm.worker_rollout_generation[fleet].statistic == "Maximum" &&
      aws_cloudwatch_metric_alarm.worker_rollout_generation[fleet].comparison_operator == "LessThanThreshold" &&
      aws_cloudwatch_metric_alarm.worker_rollout_generation[fleet].threshold == 1 &&
      aws_cloudwatch_metric_alarm.worker_rollout_generation[fleet].treat_missing_data == "breaching"
    ])
    error_message = "Each fleet needs a routable alarm for a rollout generation that stays unknown."
  }

  assert {
    condition     = toset(jsondecode(aws_cloudwatch_event_rule.fleet[0].event_pattern).detail.AutoScalingGroupName) == toset(output.asg_names)
    error_message = "The fleet rule must include exactly the managed primary and fallback ASGs."
  }

  assert {
    condition     = aws_sqs_queue.events[0].sqs_managed_sse_enabled && aws_sqs_queue.events_dlq[0].sqs_managed_sse_enabled && aws_sqs_queue.events[0].message_retention_seconds == 86400 && aws_sqs_queue.events_dlq[0].message_retention_seconds == 345600 && jsondecode(aws_sqs_queue.events[0].redrive_policy).deadLetterTargetArn == aws_sqs_queue.events_dlq[0].arn && jsondecode(aws_sqs_queue.events[0].redrive_policy).maxReceiveCount == 5
    error_message = "Event queues must use SQS-managed encryption, bounded retention and a five-receive dead-letter policy."
  }

  assert {
    condition     = toset(jsondecode(aws_cloudwatch_event_rule.spot[0].event_pattern).source) == toset(["aws.ec2"]) && toset(jsondecode(aws_cloudwatch_event_rule.spot[0].event_pattern)["detail-type"]) == toset(["EC2 Instance Rebalance Recommendation", "EC2 Spot Instance Interruption Warning"]) && toset(jsondecode(aws_cloudwatch_event_rule.spot[0].event_pattern).account) == toset(["000000000000"]) && toset(jsondecode(aws_cloudwatch_event_rule.spot[0].event_pattern).region) == toset(["eu-north-1"])
    error_message = "The spot rule must select only the two account and region scoped EC2 notices."
  }

  assert {
    condition     = toset(jsondecode(aws_cloudwatch_event_rule.fleet[0].event_pattern).source) == toset(["aws.autoscaling"]) && toset(jsondecode(aws_cloudwatch_event_rule.fleet[0].event_pattern)["detail-type"]) == toset(["EC2 Instance Launch Successful", "EC2 Instance Launch Unsuccessful", "EC2 Instance Terminate Successful"]) && toset(jsondecode(aws_cloudwatch_event_rule.fleet[0].event_pattern).account) == toset(["000000000000"]) && toset(jsondecode(aws_cloudwatch_event_rule.fleet[0].event_pattern).region) == toset(["eu-north-1"])
    error_message = "The fleet rule must select only the specified account and region scoped ASG events."
  }

  assert {
    condition     = jsondecode(aws_sqs_queue_policy.events[0].policy).Statement[0].Principal.Service == "events.amazonaws.com" && jsondecode(aws_sqs_queue_policy.events[0].policy).Statement[0].Action == "sqs:SendMessage" && toset(jsondecode(aws_sqs_queue_policy.events[0].policy).Statement[0].Condition.ArnEquals["aws:SourceArn"]) == toset([aws_cloudwatch_event_rule.spot[0].arn, aws_cloudwatch_event_rule.fleet[0].arn]) && jsondecode(aws_sqs_queue_policy.events[0].policy).Statement[0].Condition.StringEquals["aws:SourceAccount"] == "000000000000"
    error_message = "Only the two deployment rules in this account may send events to the queue."
  }

  assert {
    condition     = jsondecode(aws_sqs_queue_policy.events[0].policy).Statement[1].Effect == "Deny" && jsondecode(aws_sqs_queue_policy.events[0].policy).Statement[1].Condition.Bool["aws:SecureTransport"] == "false" && jsondecode(aws_sqs_queue_policy.events_dlq[0].policy).Statement[0].Effect == "Deny" && jsondecode(aws_sqs_queue_policy.events_dlq[0].policy).Statement[0].Condition.Bool["aws:SecureTransport"] == "false"
    error_message = "Both queues must reject insecure transport."
  }

  assert {
    condition     = aws_cloudwatch_event_target.spot[0].arn == aws_sqs_queue.events[0].arn && aws_cloudwatch_event_target.fleet[0].arn == aws_sqs_queue.events[0].arn && strcontains(output.gang_toml, "events_queue_url = \"${output.events_queue_url}\"")
    error_message = "Both rules must target the queue and the shared configuration must expose its URL."
  }

  assert {
    condition     = strcontains(output.gang_toml, "[fleets.options.fallback]") && strcontains(output.gang_toml, "retry_spot_after = \"5m\"") && strcontains(output.gang_toml, "drain_on_demand_first = true")
    error_message = "A fallback fleet must render [fleets.options.fallback] with the default retry_spot_after and drain_on_demand_first."
  }

  assert {
    condition     = can(regex("gang-worker-x86-64(.|\n)*\\[fleets\\.options\\.fallback\\](.|\n)*gang-worker-aarch64", output.gang_toml)) && length(regexall("\\[fleets\\.options\\.fallback\\]", output.gang_toml)) == 1
    error_message = "The fallback table must sit in the spot fleet's section, and no other fleet may render it."
  }
}

run "rejects_fallback_on_on_demand_fleet" {
  command = plan

  variables {
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "on-demand"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
        fallback           = {}
      },
    ]
  }

  expect_failures = [
    var.fleets,
  ]
}

run "rejects_warm_pool_without_on_demand_group" {
  command = plan

  variables {
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
        warm_pool_size     = 2
      },
    ]
  }

  expect_failures = [
    var.fleets,
  ]
}

run "listeners_use_the_network_ports" {
  command = plan

  assert {
    condition     = can(regex("(?m)^listen = \"0\\.0\\.0\\.0:${module.network.public_port}\"$", output.gang_toml))
    error_message = "gang.toml listen must bind the public listener to the network module's public_port."
  }

  assert {
    condition     = can(regex("(?m)^worker_listen = \"0\\.0\\.0\\.0:${module.network.worker_port}\"$", output.gang_toml))
    error_message = "gang.toml worker_listen must bind the worker listener to the network module's worker_port."
  }

  assert {
    condition     = strcontains(output.worker_endpoint, ":${module.network.worker_port}")
    error_message = "The worker endpoint must carry the network module's worker_port."
  }
}

run "workload_token_audience_is_rendered_escaped" {
  command = plan

  variables {
    workload_token_audience = "exa\"mple\naudience"
  }

  assert {
    condition     = strcontains(output.gang_toml, "[provisioner.aws.workload_token]\naudience = \"exa\\\"mple\\naudience\"")
    error_message = "[provisioner.aws.workload_token] audience must be the JSON-escaped form of the audience."
  }

  assert {
    condition     = strcontains(output.gang_toml, "[identity.providers.aws-workers.oidc]") && strcontains(output.gang_toml, "audience = \"exa\\\"mple\\naudience\"")
    error_message = "The aws-workers OIDC audience must be the JSON-escaped form of the audience."
  }

  assert {
    condition     = !strcontains(output.gang_toml, "exa\"mple\naudience")
    error_message = "The audience must never appear with a raw double quote or newline in gang.toml."
  }
}

run "controller_secret_parameters_are_accepted_and_not_rendered" {
  command = plan

  variables {
    controller_secret_parameters = {
      "dashboard-client-secret" = "/gang/secrets/dashboard-client-secret"
      "github-app-key"          = "/gang/secrets/github-app-key"
    }
    controller_secret_parameters_kms_key_arn = "arn:aws:kms:eu-north-1:000000000000:key/example"
  }

  assert {
    condition     = !strcontains(output.gang_toml, "/gang/secrets/")
    error_message = "gang.toml must not carry controller secret parameter names or values; secrets are referenced only by file path under /etc/gang/secrets."
  }
}

run "manage_outbound_web_identity_federation_false_plans_without_creating_federation" {
  command = plan

  variables {
    manage_outbound_web_identity_federation = false
  }

  assert {
    condition     = output.issuer_url != ""
    error_message = "With manage_outbound_web_identity_federation = false the issuer URL must still resolve from the account's existing federation."
  }
}

run "ca_signer_is_the_controller_role" {
  command = plan

  assert {
    condition     = module.storage.ca_signer_role_arn == module.controller.role_arn
    error_message = "The CA key must let only the controller role sign."
  }

  assert {
    condition     = module.storage.ca_signer_role_arn != module.worker_fleet.role_arn
    error_message = "The worker role must never be the CA signer."
  }
}

run "rejects_unknown_fleet_isa" {
  command = plan

  variables {
    default_isa = "riscv"
    fleets = [{
      name               = "worker"
      isa                = "riscv"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "200GiB"
    }]
  }

  expect_failures = [var.fleets]
}

run "rejects_zero_fleet_disk" {
  command = plan

  variables {
    fleets = [{
      name               = "worker"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "0B"
    }]
  }

  expect_failures = [var.fleets]
}

run "rejects_overflowing_fleet_disk" {
  command = plan

  variables {
    fleets = [{
      name               = "worker"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "16777216TiB"
    }]
  }

  expect_failures = [var.fleets]
}

run "accepts_nonzero_fleet_disk_with_leading_zeroes" {
  command = plan

  variables {
    fleets = [{
      name               = "worker"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "0001B"
    }]
  }
}

run "rejects_min_instances_above_max_instances" {
  command = plan

  variables {
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 4
        min_instances      = 5
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }

  expect_failures = [
    var.fleets,
  ]
}

run "rejects_zero_vcpus_per_instance" {
  command = plan

  variables {
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 0
        disk_per_instance  = "200GiB"
      },
    ]
  }

  expect_failures = [
    var.fleets,
  ]
}

run "rejects_vcpus_per_instance_above_u32" {
  command = plan

  variables {
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 4
        vcpus_per_instance = 4294967296
        disk_per_instance  = "200GiB"
      },
    ]
  }

  expect_failures = [
    var.fleets,
  ]
}

run "rejects_zero_max_instances" {
  command = plan

  variables {
    fleets = [
      {
        name               = "gang-worker-x86-64"
        isa                = "x86-64"
        capacity           = "spot"
        instance_types     = ["c6id.4xlarge"]
        max_instances      = 0
        vcpus_per_instance = 15
        disk_per_instance  = "200GiB"
      },
    ]
  }

  expect_failures = [
    var.fleets,
  ]
}

run "rejects_zero_poll_interval" {
  command = plan

  variables {
    gang_settings = {
      poll_interval = "0s"
    }
  }

  expect_failures = [
    var.gang_settings,
  ]
}

run "rejects_malformed_poll_interval" {
  command = plan

  variables {
    gang_settings = {
      poll_interval = "three seconds"
    }
  }

  expect_failures = [
    var.gang_settings,
  ]
}

run "rejects_sub_second_client_action_timeout" {
  command = plan

  variables {
    gang_settings = {
      client_action_timeout = "1500ms"
    }
  }

  expect_failures = [
    var.gang_settings,
  ]
}

run "accepts_whole_second_client_action_timeout_in_ms" {
  command = plan

  variables {
    gang_settings = {
      client_action_timeout = "2000ms"
      poll_interval         = "500ms"
    }
  }

  assert {
    condition     = strcontains(output.gang_toml, "client_action_timeout = \"2000ms\"")
    error_message = "A whole-second client_action_timeout written in ms must be accepted and rendered verbatim."
  }
}

run "sqlite_instance_shape" {
  command = plan

  assert {
    condition     = output.controller_shape == "instance" && strcontains(output.gang_toml, "[database.sqlite]") && !strcontains(output.gang_toml, "execution_listen")
    error_message = "The default deployment must retain the single SQLite controller configuration."
  }
  assert {
    condition     = output.controller_config_digest == null
    error_message = "SQLite must not pass a group configuration digest to its controller."
  }
  assert {
    condition     = output.controller_count == 1 && output.controller_service_name == null && output.controller_cluster_name == null && output.controller_task_definition_arn == null && output.controller_capacity_asg_name == null && contains(keys(output.images), "controller") && strcontains(output.gang_toml, "stop_timeout = \"2460s\"")
    error_message = "SQLite must retain its controller AMI and standalone shape and render the default drain timeout."
  }
}

run "sqlite_renders_custom_stop_timeout" {
  command = plan
  variables {
    controller_stop_timeout_seconds = 3600
  }
  assert {
    condition     = strcontains(output.gang_toml, "stop_timeout = \"3600s\"")
    error_message = "A SQLite controller must receive its configured drain timeout."
  }
}

run "rejects_unknown_database_engine" {
  command = plan
  variables { database = { engine = "mysql" } }
  expect_failures = [var.database]
}

run "rejects_multiple_sqlite_controllers" {
  command = plan
  variables {
    controller_count = 2
    nat_mode         = "per_az"
  }
  expect_failures = [var.controller_count]
}

# Correctness: Defaults resolve each used architecture from this module's release.
run "default_images_from_release" {
  command = plan

  assert {
    condition = toset(keys(local.image_lookups)) == toset([
      "072320588884/x86_64/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      "072320588884/aarch64/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    ])
    error_message = "The default images must use the release publisher and both fleet architectures."
  }

  assert {
    condition     = data.http.sha256sums[0].url == "https://github.com/leadingterm/gang/releases/download/v${local.version}/SHA256SUMS" && can(regex("^[0-9]+\\.[0-9]+\\.[0-9]+", local.version))
    error_message = "The release URL must use the module's Cargo version and default repository."
  }
}

# Correctness: Select the x86 digest even when the ARM digest appears first.
run "single_architecture_uses_matching_digest" {
  command = plan

  variables {
    fleets = [{
      name               = "worker"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "200GiB"
    }]
  }

  override_data {
    target = data.http.sha256sums
    values = {
      status_code   = 200
      response_body = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb  gang-image-aarch64.raw.zst\naaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  gang-image-x86_64.raw.zst\n"
    }
  }

  assert {
    condition     = toset(keys(local.image_lookups)) == toset(["072320588884/x86_64/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"])
    error_message = "The x86-only deployment must use the x86 digest, not the first manifest line."
  }

  assert {
    condition     = alltrue([for image in data.aws_ami.image : anytrue([for filter in image.filter : filter.name == "architecture" && toset(filter.values) == toset(["x86_64"])])])
    error_message = "The x86 AMI lookup must filter for the x86_64 architecture."
  }
}

# Correctness: An unavailable release cannot provide trusted image hashes.
run "release_missing_fails" {
  command = plan

  override_data {
    target = data.http.sha256sums
    values = {
      status_code   = 404
      response_body = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  gang-image-aarch64.raw.zst\naaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  gang-image-x86_64.raw.zst\n"
    }
  }

  expect_failures = [data.http.sha256sums]
}

# Correctness: A successful manifest response must list every required architecture.
run "release_missing_architecture_fails" {
  command = plan

  override_data {
    target = data.http.sha256sums
    values = {
      status_code   = 200
      response_body = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  gang-image-x86_64.raw.zst\n"
    }
  }

  expect_failures = [data.http.sha256sums]
}

# Correctness: Each required image must appear exactly once in the manifest.
run "release_duplicate_architecture_fails" {
  command = plan

  override_data {
    target = data.http.sha256sums
    values = {
      status_code   = 200
      response_body = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  gang-image-aarch64.raw.zst\naaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  gang-image-x86_64.raw.zst\nbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb  gang-image-x86_64.raw.zst\n"
    }
  }

  expect_failures = [data.http.sha256sums]
}

# Security: An AMI whose shared digest differs from the release is rejected.
run "tag_mismatch_fails" {
  command = plan

  override_data {
    target = data.aws_ami.image
    values = {
      name             = "gang-x86_64-aaaaaaaaaaaaaaaa"
      boot_mode        = "uefi"
      tags             = { "ec2:SharedTag/ImageSha256" = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "ec2:SharedTag/ActionEnvironment" = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" }
      deprecation_time = ""
    }
  }

  expect_failures = [data.aws_ami.image]
}

run "missing_action_environment_fails" {
  command = plan
  override_data {
    target = data.aws_ami.image
    values = {
      name             = "gang-x86_64-aaaaaaaaaaaaaaaa"
      boot_mode        = "uefi"
      tags             = { "ec2:SharedTag/ImageSha256" = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }
      deprecation_time = ""
    }
  }
  expect_failures = [data.aws_ami.image]
}

run "malformed_action_environment_fails" {
  command = plan
  override_data {
    target = data.aws_ami.image
    values = {
      name             = "gang-x86_64-aaaaaaaaaaaaaaaa"
      boot_mode        = "uefi"
      tags             = { "ec2:SharedTag/ImageSha256" = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "ec2:SharedTag/ActionEnvironment" = "host:invalid" }
      deprecation_time = ""
    }
  }
  expect_failures = [data.aws_ami.image]
}

# Security: Gang images must boot using UEFI.
run "legacy_boot_mode_fails" {
  command = plan

  override_data {
    target = data.aws_ami.image
    values = {
      name             = "gang-x86_64-aaaaaaaaaaaaaaaa"
      boot_mode        = "legacy-bios"
      tags             = { "ec2:SharedTag/ImageSha256" = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "ec2:SharedTag/ActionEnvironment" = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" }
      deprecation_time = ""
    }
  }

  expect_failures = [data.aws_ami.image]
}

# Correctness: Explicit architecture images do not request the release manifest.
run "explicit_images_skip_release" {
  command = plan

  variables {
    images = {
      x86_64  = { owner = "self", sha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }
      aarch64 = { owner = "self", sha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }
    }
  }

  assert {
    condition     = length(data.http.sha256sums) == 0 && alltrue([for image in values(local.image_lookups) : image.owner == "self"]) && length(local.image_lookups) == 2
    error_message = "Explicit images must use self and skip the release manifest."
  }
}

run "explicit_images_require_release_tag" {
  command = plan

  variables {
    release_tag = null
    images = {
      x86_64 = { owner = "self", sha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }
    }
  }

  expect_failures = [terraform_data.config_generation]
}

# Correctness: A fleet override selects its own image instead of its architecture default.
run "fleet_image_override" {
  command = plan

  variables {
    images = {
      x86_64 = { owner = "self", sha256 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" }
    }
    fleets = [{
      name               = "worker"
      isa                = "x86-64"
      capacity           = "spot"
      image              = { owner = "000000000000", sha256 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" }
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "200GiB"
    }]
  }

  override_data {
    target = data.aws_ami.image
    values = {
      id               = "ami-00000000000000001"
      name             = "gang-x86_64-bbbbbbbbbbbbbbbb"
      boot_mode        = "uefi"
      tags             = { "ec2:SharedTag/ImageSha256" = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "ec2:SharedTag/ActionEnvironment" = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd" }
      deprecation_time = ""
    }
  }

  assert {
    condition     = output.images["worker"] == data.aws_ami.image["000000000000/x86_64/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"].id
    error_message = "The worker image must be the AMI resolved for its fleet override."
  }

  assert {
    condition     = strcontains(output.gang_toml, "action_environment = \"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd\"")
    error_message = "The override's selected AMI supplies its own action environment."
  }
}

# Correctness: An ARM controller selects the aarch64 image.
run "arm_controller_uses_aarch64_image" {
  command = plan

  override_data {
    target = data.aws_ec2_instance_type.controller
    values = {
      boot_modes              = ["uefi"]
      supported_architectures = ["arm64"]
    }
  }

  assert {
    condition     = local.node_images["controller"].architecture == "aarch64"
    error_message = "An ARM controller must use the aarch64 image."
  }

  assert {
    condition     = anytrue([for filter in data.aws_ami.image["072320588884/aarch64/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"].filter : filter.name == "architecture" && toset(filter.values) == toset(["arm64"])])
    error_message = "The aarch64 AMI lookup must filter for the AWS arm64 architecture."
  }
}

run "fleet_image_requires_release_tag" {
  command = plan

  variables {
    release_tag = null
    fleets = [{
      name               = "worker"
      isa                = "x86-64"
      capacity           = "spot"
      image              = { owner = "self", sha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "200GiB"
    }]
  }

  expect_failures = [terraform_data.config_generation]
}

# Correctness: Images already deprecated trigger the retention warning.
run "deprecation_warns" {
  command = plan

  override_data {
    target = data.aws_ami.image
    values = {
      name             = "gang-x86_64-aaaaaaaaaaaaaaaa"
      boot_mode        = "uefi"
      tags             = { "ec2:SharedTag/ImageSha256" = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "ec2:SharedTag/ActionEnvironment" = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" }
      deprecation_time = "2000-01-01T00:00:00Z"
    }
  }

  expect_failures = [check.images_current]
}

# Correctness: A deprecation beyond the warning window does not warn.
run "deprecation_beyond_window_passes" {
  command = plan

  override_data {
    target = data.aws_ami.image
    values = {
      name             = "gang-x86_64-aaaaaaaaaaaaaaaa"
      boot_mode        = "uefi"
      tags             = { "ec2:SharedTag/ImageSha256" = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "ec2:SharedTag/ActionEnvironment" = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" }
      deprecation_time = "2099-01-01T00:00:00Z"
    }
  }
}

# Correctness: A fleet cannot collide with the controller's image key.
run "fleet_named_controller_rejected" {
  command = plan

  variables {
    fleets = [{
      name               = "controller"
      isa                = "x86-64"
      capacity           = "spot"
      instance_types     = ["c6id.4xlarge"]
      max_instances      = 4
      vcpus_per_instance = 15
      disk_per_instance  = "200GiB"
    }]
  }

  expect_failures = [var.fleets]
}

# Correctness: Only supported architectures may appear as image keys.
run "images_invalid_architecture_rejected" {
  command = plan

  variables {
    images = {
      riscv = { owner = "self", sha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }
    }
  }

  expect_failures = [var.images]
}

# Security: Image digests must be lowercase, complete SHA-256 values.
run "images_invalid_sha256_rejected" {
  command = plan

  variables {
    images = {
      x86_64 = { owner = "self", sha256 = "not-a-sha256" }
    }
  }

  expect_failures = [var.images]
}

# Security: Image owners must be self or an AWS account ID.
run "images_invalid_owner_rejected" {
  command = plan

  variables {
    images = {
      x86_64 = { owner = "not-an-account", sha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }
    }
  }

  expect_failures = [var.images]
}

run "aws_events_disabled_by_default" {
  command = apply

  assert {
    condition     = length(aws_sqs_queue.events) == 0 && length(aws_sqs_queue.events_dlq) == 0 && length(aws_cloudwatch_event_rule.spot) == 0 && length(aws_cloudwatch_event_rule.fleet) == 0 && output.events_queue_url == null && output.events_dead_letter_queue_url == null && !strcontains(output.gang_toml, "events_queue_url")
    error_message = "AWS event resources and configuration must be absent until explicitly enabled after upgrading images."
  }
}

run "aws_events_custom_retention_and_redrive" {
  command = apply

  variables {
    aws_events_enabled                       = true
    aws_events_retention_seconds             = 7200
    aws_events_dead_letter_retention_seconds = 172800
    aws_events_max_receive_count             = 9
  }

  assert {
    condition     = aws_sqs_queue.events[0].message_retention_seconds == 7200 && aws_sqs_queue.events_dlq[0].message_retention_seconds == 172800 && jsondecode(aws_sqs_queue.events[0].redrive_policy).maxReceiveCount == 9
    error_message = "Configured retention and receive limits must reach the queues."
  }
}

run "aws_events_rejects_short_retention" {
  command = plan

  variables {
    aws_events_retention_seconds = 59
  }

  expect_failures = [var.aws_events_retention_seconds]
}

run "aws_events_rejects_excessive_dead_letter_retention" {
  command = plan

  variables {
    aws_events_dead_letter_retention_seconds = 1209601
  }

  expect_failures = [var.aws_events_dead_letter_retention_seconds]
}

run "aws_events_rejects_shorter_dead_letter_retention" {
  command = plan

  variables {
    aws_events_retention_seconds             = 86400
    aws_events_dead_letter_retention_seconds = 3600
  }

  expect_failures = [var.aws_events_dead_letter_retention_seconds]
}

run "aws_events_rejects_invalid_receive_count" {
  command = plan

  variables {
    aws_events_max_receive_count = 1001
  }

  expect_failures = [var.aws_events_max_receive_count]
}

run "aws_events_rejects_fractional_retention" {
  command = plan

  variables {
    aws_events_retention_seconds = 60.5
  }

  expect_failures = [var.aws_events_retention_seconds]
}

run "aws_events_rejects_fractional_dead_letter_retention" {
  command = plan

  variables {
    aws_events_dead_letter_retention_seconds = 86400.5
  }

  expect_failures = [var.aws_events_dead_letter_retention_seconds]
}

run "aws_events_rejects_fractional_receive_count" {
  command = plan

  variables {
    aws_events_max_receive_count = 1.5
  }

  expect_failures = [var.aws_events_max_receive_count]
}

run "rejects_config_name_with_empty_segment" {
  command = plan
  variables { config_parameter_name = "/gang//config" }
  expect_failures = [var.config_parameter_name]
}

run "rejects_reserved_config_name" {
  command = plan
  variables { config_parameter_name = "/SSM/config" }
  expect_failures = [var.config_parameter_name]
}

run "rejects_config_name_too_deep" {
  command = plan
  variables { config_parameter_name = "/a/a/a/a/a/a/a/a/a/a/a/a/a/a" }
  expect_failures = [var.config_parameter_name]
}

run "accepts_base_namespace_secret" {
  command = plan
  variables { controller_secret_parameters = { token = "/gang/gang.toml" } }
  assert {
    condition     = contains(module.controller.secret_parameter_arns, "arn:aws:ssm:eu-north-1:000000000000:parameter/gang/gang.toml")
    error_message = "The namespace itself is not a managed configuration parameter."
  }
}

run "rejects_generation_secret_overlap" {
  command = plan
  variables { controller_secret_parameters = { token = "/gang/gang.toml/generations/secret" } }
  expect_failures = [terraform_data.input_checks]
}

run "accepts_unrelated_secret" {
  command = plan
  variables { controller_secret_parameters = { token = "/gang/secrets/token" } }
  assert {
    condition     = contains(module.controller.secret_parameter_arns, "arn:aws:ssm:eu-north-1:000000000000:parameter/gang/secrets/token")
    error_message = "An unrelated controller secret remains accessible to the controller."
  }
}

run "default_release_tag" {
  command = plan
  variables { release_tag = null }
  assert {
    condition     = data.http.sha256sums[0].url == "https://github.com/${var.release_repository}/releases/download/v${local.version}/SHA256SUMS"
    error_message = "Default release URL must use the module version."
  }
}

run "release_tag_must_match_module" {
  command = plan
  variables { release_tag = "v0.0.0" }
  expect_failures = [terraform_data.config_generation]
}

run "invalid_release_tag" {
  command = plan
  variables { release_tag = "../bad" }
  expect_failures = [var.release_tag]
}

# The default fleets have two fleets of max_instances 4, so with http2_max_connections = 1 the
# listeners can hold 1 + 6 * (8 + 2 cordons) = 61 connections of 65535 B: 3997635 B. Without the
# cordons it would be 49 connections, 3211215 B; without the worker term, 65535 B.
run "rejects_a_transport_budget_that_omits_the_worker_connections" {
  command = plan

  variables {
    http2_max_connections         = 1
    http2_transport_memory_budget = "65535B"
  }

  expect_failures = [var.http2_transport_memory_budget]
}

run "rejects_a_transport_budget_that_omits_the_cordons" {
  command = plan

  variables {
    http2_max_connections         = 1
    http2_transport_memory_budget = "3600000B"
  }

  expect_failures = [var.http2_transport_memory_budget]
}

run "accepts_the_exact_transport_budget_the_listeners_need" {
  command = plan

  variables {
    http2_max_connections         = 1
    http2_transport_memory_budget = "3997635B"
  }

  assert {
    condition     = can(regex("(?s)\\[server\\.http2\\][^\\[]*transport_memory_budget = \"3997635B\"\n", output.gang_toml))
    error_message = "The exact budget must render."
  }
}

run "rejects_one_byte_less_than_the_transport_budget_the_listeners_need" {
  command = plan

  variables {
    http2_max_connections         = 1
    http2_transport_memory_budget = "3997634B"
  }

  expect_failures = [var.http2_transport_memory_budget]
}

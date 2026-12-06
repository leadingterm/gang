override_data {
  target = module.controller.data.aws_ec2_instance_type.this
  values = { supported_architectures = ["arm64"], boot_modes = ["uefi"], burstable_performance_supported = true, default_vcpus = 2, memory_size = 8192 }
}

mock_provider "aws" {
  mock_data "aws_ami" {
    defaults = { root_device_name = "/dev/xvda" }
  }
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

  mock_data "aws_caller_identity" {
    defaults = { account_id = "000000000000" }
  }

  mock_data "aws_network_interface" {
    defaults = { private_ips = ["10.20.1.10", "10.20.1.11"] }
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
  target = data.aws_ami.image
  values = {
    name             = "gang-x86_64-aaaaaaaaaaaaaaaa"
    boot_mode        = "uefi"
    tags             = { "ec2:SharedTag/ImageSha256" = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "ec2:SharedTag/ActionEnvironment" = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" }
    deprecation_time = ""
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

override_resource {
  target = module.storage.aws_ssm_parameter.postgres_password
  values = {
    arn = "arn:aws:ssm:eu-north-1:000000000000:parameter/gang/database-password"
  }
}

override_data {
  target = module.storage.data.aws_iam_policy_document.ca_key
  values = {
    json = "{}"
  }
}

override_module {
  target = module.network
  outputs = {
    vpc_id                       = "vpc-test"
    vpc_cidr_block               = "10.20.0.0/16"
    vpc_ipv6_cidr_blocks         = []
    availability_zones           = ["az-a", "az-b"]
    public_subnet_ids            = ["subnet-public-a", "subnet-public-b"]
    public_subnet_cidr_blocks    = ["10.20.0.0/20", "10.20.16.0/20"]
    public_subnets_by_az         = { "az-a" = "subnet-public-a", "az-b" = "subnet-public-b" }
    private_subnet_ids           = { "az-a" = "subnet-private-a", "az-b" = "subnet-private-b" }
    controller_security_group_id = "sg-controller"
    worker_security_group_id     = "sg-worker"
    controller_eip_allocation_id = null
    controller_public_ip         = null
    controller_public_dns        = null
    controller_private_ip        = "10.20.0.10"
    controller_private_dns       = "ip-10-20-0-10.eu-north-1.compute.internal"
    nat_public_ips               = ["203.0.113.10"]
    public_port                  = 443
    worker_port                  = 9090
    health_port                  = 8080
  }
}

variables {
  release_tag             = "v${regex("(?ms)^\\[workspace\\.package\\]$.*?^version = \"([^\"]+)\"$", file("../../../../Cargo.toml"))[0]}"
  client_token_providers  = ["google", "github-actions"]
  region                  = "eu-north-1"
  cidr_block              = "10.20.0.0/16"
  cache_bucket_name       = "example-gang-cache"
  controller_image_digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  default_isa             = "x86-64"
  trust_domain            = "example.com"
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



# The controller module rejects a host whose task memory is below this sum (its own tests pin that);
# here the deployment must hand it the transport budget it renders plus the pinned defaults.
run "the_controller_is_given_the_declared_memory_of_the_rendered_budgets" {
  command = plan
  variables {
    database                      = { engine = "postgres", postgres = { rds = {} } }
    controller_count              = 1
    hostname                      = "gang.example.com"
    load_balancer                 = {}
    nat_mode                      = "per_az"
    http2_transport_memory_budget = "2GiB"
  }

  assert {
    # transport 2 GiB; in-flight blobs 1 GiB; history 512 MiB; retained operations 384 MiB; small
    # blobs and upload buffers 256 MiB each; the existence cache 102 760 448 B; the reserve 1.5 GiB.
    condition     = output.controller_declared_memory_bytes == 2147483648 + 1073741824 + 536870912 + 402653184 + 268435456 + 268435456 + 102760448 + 1610612736
    error_message = "The declared memory must be the rendered budgets plus the memory.json defaults and the reserve."
  }
}

run "the_declared_memory_follows_the_s3_cache_tuning_the_module_renders" {
  command = apply
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning = {
      max_retries                      = 3
      retry_delay                      = "500ms"
      retry_jitter_percent             = 20
      multipart_max_concurrent_uploads = 10
      min_remaining_lifetime           = "12h"
      head_concurrency                 = 64
      refresh_concurrency              = 65535
      single_put_max                   = "5MiB"
      upload_buffer_bytes              = "512MiB"
      existence_cache_entries          = 1000
      existence_ttl                    = "1h"
      small_blob_cache_bytes           = "0B"
      small_blob_max_bytes             = "5MiB"
      existence_snapshot               = false
    }
  }

  assert {
    # 1000 entries: 1000 x 64 B nodes and next_pow2(1000 x 8 / 7) = 2048 buckets of 17 B.
    condition     = output.controller_declared_memory_bytes == 1073741824 + 1073741824 + 536870912 + 402653184 + 0 + 536870912 + (64000 + 34816) + 1610612736
    error_message = "The declared memory must count the S3 cache budgets that gang.toml sets."
  }

  assert {
    condition = alltrue([for line in [
      "[cache.s3.tuning]",
      "max_retries = 3",
      "retry_delay = \"500ms\"",
      "retry_jitter_percent = 20",
      "head_concurrency = 64",
      "upload_buffer_bytes = \"512MiB\"",
      "small_blob_cache_bytes = \"0B\"",
      "existence_cache_entries = 1000",
      "existence_snapshot = false",
      "multipart_max_concurrent_uploads = 10",
      "min_remaining_lifetime = \"12h\"",
      "refresh_concurrency = 65535",
      "single_put_max = \"5MiB\"",
      "existence_ttl = \"1h\"",
      "small_blob_max_bytes = \"5MiB\"",
    ] : strcontains(output.gang_toml, line)])
    error_message = "gang.toml must carry every S3 tuning key the plan counted."
  }
}

run "the_default_s3_tuning_writes_no_table" {
  command = apply
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
  }

  assert {
    condition     = !strcontains(output.gang_toml, "[cache.s3.tuning]")
    error_message = "With no tuning set the controller's defaults apply and no table is written."
  }
}

run "rejects_a_single_put_max_below_5mib" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { single_put_max = "4MiB" }
  }
  expect_failures = [var.s3_cache_tuning]
}

run "rejects_a_retry_jitter_above_100" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { retry_jitter_percent = 101 }
  }
  expect_failures = [var.s3_cache_tuning]
}

run "rejects_a_refresh_concurrency_above_65535" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { refresh_concurrency = 65536 }
  }
  expect_failures = [var.s3_cache_tuning]
}

run "rejects_a_zero_upload_buffer" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { upload_buffer_bytes = "0B" }
  }
  expect_failures = [var.s3_cache_tuning]
}

run "rejects_a_zero_retry_delay" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { retry_delay = "0s" }
  }
  expect_failures = [var.s3_cache_tuning]
}

run "rejects_zero_existence_cache_entries" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { existence_cache_entries = 0 }
  }
  expect_failures = [var.s3_cache_tuning]
}

run "rejects_more_existence_cache_entries_than_the_controller_takes" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { existence_cache_entries = 1099511627777 }
  }
  expect_failures = [var.s3_cache_tuning]
}

run "rejects_zero_head_concurrency" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { head_concurrency = 0 }
  }
  expect_failures = [var.s3_cache_tuning]
}

run "rejects_a_fractional_max_retries" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { max_retries = 1.5 }
  }
  expect_failures = [var.s3_cache_tuning]
}

run "rejects_an_upload_buffer_below_the_largest_upload" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { upload_buffer_bytes = "135298147B" }
  }
  expect_failures = [terraform_data.input_checks]
}

run "rejects_an_upload_concurrency_the_default_buffer_cannot_fund" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { multipart_max_concurrent_uploads = 64 }
  }
  expect_failures = [terraform_data.input_checks]
}

run "rejects_a_single_put_max_the_default_buffer_cannot_fund" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { single_put_max = "96MiB" }
  }
  expect_failures = [terraform_data.input_checks]
}

run "accepts_an_upload_buffer_that_exactly_funds_the_largest_upload" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { upload_buffer_bytes = "135298148B" }
  }
}

run "rejects_a_small_blob_limit_above_the_single_request_limit" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { small_blob_max_bytes = "6MiB" }
  }
  expect_failures = [var.s3_cache_tuning]
}

run "extra_config_toml_cannot_set_a_declared_s3_budget" {
  command = plan
  variables {
    database          = { engine = "postgres", postgres = { rds = {} } }
    controller_count  = 1
    hostname          = "gang.example.com"
    load_balancer     = {}
    nat_mode          = "per_az"
    extra_config_toml = "[cache.s3.tuning]\nupload_buffer_bytes = \"1GiB\"\n"
  }
  expect_failures = [var.extra_config_toml]
}

run "extra_config_toml_cannot_open_a_quoted_cache_s3_tuning_table" {
  command = plan
  variables {
    database          = { engine = "postgres", postgres = { rds = {} } }
    controller_count  = 1
    hostname          = "gang.example.com"
    load_balancer     = {}
    nat_mode          = "per_az"
    extra_config_toml = "[cache.\"s3\".tuning]\nmax_retries = 2\n"
  }
  expect_failures = [var.extra_config_toml]
}

run "extra_config_toml_cannot_set_a_declared_s3_budget_by_a_literal_key" {
  command = plan
  variables {
    database          = { engine = "postgres", postgres = { rds = {} } }
    controller_count  = 1
    hostname          = "gang.example.com"
    load_balancer     = {}
    nat_mode          = "per_az"
    extra_config_toml = "[server.roles]\n'upload_buffer_bytes' = \"1GiB\"\n"
  }
  expect_failures = [var.extra_config_toml]
}

run "rejects_an_upload_buffer_one_byte_below_the_largest_sampled_upload" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { single_put_max = "64MiB", upload_buffer_bytes = "210226175B" }
  }
  expect_failures = [terraform_data.input_checks]
}

run "accepts_an_upload_buffer_that_exactly_funds_the_largest_sampled_upload" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { single_put_max = "64MiB", upload_buffer_bytes = "210226176B" }
  }
}

# `single_put_max` of 67108865 B is not a whole number of 1 KiB units: the module rounds the
# sample's share, the compressed part and the list up, as the controller does. Without the rounding
# the requirement would be 210225189 B, 4059 bytes below.
run "rejects_an_upload_buffer_one_byte_below_an_unaligned_sampled_upload" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { single_put_max = "67108865B", upload_buffer_bytes = "210229247B" }
  }
  expect_failures = [terraform_data.input_checks]
}

run "accepts_an_upload_buffer_that_exactly_funds_an_unaligned_sampled_upload" {
  command = plan
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
    s3_cache_tuning  = { single_put_max = "67108865B", upload_buffer_bytes = "210229248B" }
  }
}

run "rds_group_shape" {
  command = apply
  variables {
    database         = { engine = "postgres", postgres = { rds = {} } }
    controller_count = 1
    hostname         = "gang.example.com"
    load_balancer    = {}
    nat_mode         = "per_az"
  }

  assert {
    condition     = output.controller_shape == "service" && strcontains(output.gang_toml, "[database.postgres]") && !strcontains(output.gang_toml, "[database.sqlite]") && strcontains(output.gang_toml, "host = \"${module.storage.postgres_address}\"") && module.storage.postgres_address != ""
    error_message = "RDS must use the group shape and render the instance address in the PostgreSQL section."
  }
  assert {
    condition     = !strcontains(output.gang_toml, "execution_listen") && !strcontains(output.gang_toml, "execution_endpoint") && strcontains(output.gang_toml, "endpoint = \"https://gang.example.com\"") && strcontains(output.gang_toml, "worker_endpoint = \"grpcs://gang.example.com:9090\"")
    error_message = "The PostgreSQL group must use one client endpoint and the private worker endpoint."
  }
  assert {
    condition     = !strcontains(output.gang_toml, "standby_routability_delay") && strcontains(output.gang_toml, "[server.leadership]\nrenew_interval = \"${local.health.renew_interval_seconds}s\"\ncall_timeout = \"${local.health.call_timeout_seconds}s\"")
    error_message = "PostgreSQL must render leadership intervals without a standby delay."
  }

  assert {
    condition     = strcontains(output.gang_toml, "password_file = \"/etc/gang/secrets/database-password\"") && strcontains(output.gang_toml, "ca_file = \"/etc/gang/rds-ca-bundle.pem\"")
    error_message = "RDS must use the secret password file and the bundled RDS CA."
  }
  assert {
    condition     = local.database_secret_parameters["database-password"] == module.storage.postgres_password_parameter_name && module.storage.postgres_password_parameter_name != "" && length(module.controller.secret_parameter_arns) == 1 && endswith(module.controller.secret_parameter_arns[0], ":parameter${module.storage.postgres_password_parameter_name}")
    error_message = "The controller must receive the RDS password parameter."
  }
  assert {
    condition     = output.controller_config_digest == sha256("${output.gang_toml}\npassword_version=1")
    error_message = "The RDS controller digest must include the initial password version."
  }
  assert {
    condition     = strcontains(output.gang_toml, "[server.proxy_protocol]\ntrusted_cidrs = [\"10.20.1.10/32\",\"10.20.1.11/32\"]") && !strcontains(output.gang_toml, "10.20.0.0/16")
    error_message = "Shared deployment must trust only exact NLB ENI addresses."
  }
}


run "rds_password_rotation_refreshes_controllers" {
  command = apply
  variables {
    database           = { engine = "postgres", postgres = { rds = { password_version = 2 } } }
    controller_count   = 1
    hostname           = "gang.example.com"
    load_balancer      = {}
    nat_mode           = "per_az"
    previous_gang_toml = run.rds_group_shape.gang_toml
    previous_digest    = run.rds_group_shape.controller_config_digest
  }

  assert {
    condition     = output.gang_toml == var.previous_gang_toml && output.controller_config_digest != var.previous_digest && output.controller_config_digest == sha256("${output.gang_toml}\npassword_version=2")
    error_message = "Changing only the RDS password version must change the controller digest without changing gang.toml."
  }
}


run "dynamodb_digest_unchanged" {
  command = apply
  variables {
    database      = { engine = "dynamodb" }
    hostname      = "gang.example.com"
    load_balancer = {}
  }

  assert {
    condition     = output.controller_config_digest == sha256(output.gang_toml)
    error_message = "DynamoDB controller digests must remain the SHA-256 of gang.toml."
  }
}

run "external_with_ca" {
  command = apply
  variables {
    database = { engine = "postgres", postgres = { external = {
      host = "db.example.com", database = "gang", user = "gang", password_parameter = "/gang/db/password", ca_parameter = "/gang/db/ca"
    } } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  assert {
    condition     = output.controller_shape == "service" && strcontains(output.gang_toml, "host = \"db.example.com\"") && strcontains(output.gang_toml, "port = 5432") && strcontains(output.gang_toml, "ca_file = \"/etc/gang/secrets/database-ca.pem\"")
    error_message = "External PostgreSQL must use the group shape and render its host, port and CA file."
  }
  assert {
    condition     = local.database_secret_parameters["database-password"] == "/gang/db/password" && local.database_secret_parameters["database-ca.pem"] == "/gang/db/ca" && length(module.controller.secret_parameter_arns) == 2 && anytrue([for arn in module.controller.secret_parameter_arns : endswith(arn, ":parameter/gang/db/password")]) && anytrue([for arn in module.controller.secret_parameter_arns : endswith(arn, ":parameter/gang/db/ca")])
    error_message = "The controller must receive both external PostgreSQL secret parameters."
  }
  assert {
    condition     = output.controller_config_digest == sha256(output.gang_toml)
    error_message = "External PostgreSQL controller digests must remain the SHA-256 of gang.toml."
  }
}

run "external_without_ca" {
  command = apply
  variables {
    database = { engine = "postgres", postgres = { external = {
      host = "db.example.com", port = 6432, database = "builds", user = "builder", password_parameter = "/gang/db/password"
    } } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  assert {
    condition     = strcontains(output.gang_toml, "[database.postgres]") && strcontains(output.gang_toml, "port = 6432") && strcontains(output.gang_toml, "database = \"builds\"") && strcontains(output.gang_toml, "user = \"builder\"") && !strcontains(output.gang_toml, "ca_file =") && !contains(keys(local.database_secret_parameters), "database-ca.pem") && length(module.controller.secret_parameter_arns) == 1
    error_message = "External PostgreSQL without a custom CA must use system trust and render its connection settings."
  }
}

run "rejects_postgres_without_load_balancer" {
  command = plan
  variables { database = { engine = "postgres", postgres = { rds = {} } } }
  expect_failures = [var.database]
}

run "rejects_rds_and_external" {
  command = plan
  variables {
    database = { engine = "postgres", postgres = { rds = {}, external = {
      host = "db.example.com", database = "gang", user = "gang", password_parameter = "/gang/db/password"
    } } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [var.database]
}

run "rejects_missing_postgres_source" {
  command = plan
  variables {
    database      = { engine = "postgres" }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [var.database]
}

run "rejects_postgres_with_dynamodb" {
  command = plan
  variables {
    database      = { engine = "dynamodb", postgres = { rds = {} } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [var.database]
}

run "rejects_postgres_filesystem_cache" {
  command = plan
  variables {
    database          = { engine = "postgres", postgres = { rds = {} } }
    hostname          = "gang.example.com"
    load_balancer     = {}
    extra_config_toml = "[cache.filesystem]\npath = \"/tmp/cache\""
  }
  expect_failures = [var.database]
}

run "rejects_reserved_password_secret" {
  command = plan
  variables {
    database                     = { engine = "postgres", postgres = { rds = {} } }
    hostname                     = "gang.example.com"
    load_balancer                = {}
    controller_secret_parameters = { "database-password" = "/other/password" }
  }
  expect_failures = [var.controller_secret_parameters]
}

run "rejects_reserved_ca_secret" {
  command = plan
  variables {
    database                     = { engine = "postgres", postgres = { rds = {} } }
    hostname                     = "gang.example.com"
    load_balancer                = {}
    controller_secret_parameters = { "database-ca.pem" = "/other/ca" }
  }
  expect_failures = [var.controller_secret_parameters]
}

run "rejects_single_az_rds" {
  command = plan
  variables {
    database      = { engine = "postgres", postgres = { rds = { multi_az = false } } }
    network       = { availability_zone_count = 1 }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [var.database]
}

run "rejects_zero_password_version" {
  command = plan
  variables {
    database      = { engine = "postgres", postgres = { rds = { password_version = 0 } } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [var.database]
}

run "rejects_fractional_password_version" {
  command = plan
  variables {
    database      = { engine = "postgres", postgres = { rds = { password_version = 1.5 } } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [var.database]
}

run "rejects_empty_external_host" {
  command = plan
  variables {
    database = { engine = "postgres", postgres = { external = {
      host = "", database = "gang", user = "gang", password_parameter = "/gang/db/password"
    } } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [var.database]
}

run "rejects_empty_external_database" {
  command = plan
  variables {
    database = { engine = "postgres", postgres = { external = {
      host = "db.example.com", database = " ", user = "gang", password_parameter = "/gang/db/password"
    } } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [var.database]
}

run "rejects_empty_external_user" {
  command = plan
  variables {
    database = { engine = "postgres", postgres = { external = {
      host = "db.example.com", database = "gang", user = "", password_parameter = "/gang/db/password"
    } } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [var.database]
}

run "rejects_empty_external_password_parameter" {
  command = plan
  variables {
    database = { engine = "postgres", postgres = { external = {
      host = "db.example.com", database = "gang", user = "gang", password_parameter = ""
    } } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [var.database]
}

run "rejects_external_port_zero" {
  command = plan
  variables {
    database = { engine = "postgres", postgres = { external = {
      host = "db.example.com", port = 0, database = "gang", user = "gang", password_parameter = "/gang/db/password"
    } } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [var.database]
}

run "rejects_external_port_above_range" {
  command = plan
  variables {
    database = { engine = "postgres", postgres = { external = {
      host = "db.example.com", port = 65536, database = "gang", user = "gang", password_parameter = "/gang/db/password"
    } } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [var.database]
}

run "rejects_fractional_external_port" {
  command = plan
  variables {
    database = { engine = "postgres", postgres = { external = {
      host = "db.example.com", port = 5432.5, database = "gang", user = "gang", password_parameter = "/gang/db/password"
    } } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [var.database]
}

run "rejects_external_password_in_generations" {
  command = plan
  variables {
    database = { engine = "postgres", postgres = { external = {
      host = "db.example.com", database = "gang", user = "gang", password_parameter = "/gang/gang.toml/generations/password"
    } } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [terraform_data.input_checks]
}

run "rejects_external_ca_in_generations" {
  command = plan
  variables {
    database = { engine = "postgres", postgres = { external = {
      host = "db.example.com", database = "gang", user = "gang", password_parameter = "/gang/db/password", ca_parameter = "/gang/gang.toml/generations/ca"
    } } }
    hostname      = "gang.example.com"
    load_balancer = {}
  }
  expect_failures = [terraform_data.input_checks]
}

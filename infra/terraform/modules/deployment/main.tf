data "aws_partition" "this" {}
data "aws_caller_identity" "this" {}

# Keep config generation independent of the worker module's teardown ordering.
data "aws_ec2_instance_type" "worker" {
  for_each      = toset(flatten(var.fleets[*].instance_types))
  instance_type = each.key
}

resource "terraform_data" "input_checks" {
  lifecycle {
    precondition {
      condition     = contains([for fleet in var.fleets : fleet.isa], var.default_isa)
      error_message = "default_isa must be the isa of some fleet."
    }
    precondition {
      # The 1011-character SSM limit includes the partition, region, and account ARN prefix.
      condition     = length("arn:${data.aws_partition.this.partition}:ssm:${var.region}:000000000000:parameter${local.config_parameter_name}/generations/00000000-0000-0000-0000-000000000000") <= 1011 && length(split("/", trimprefix(local.config_parameter_name, "/"))) <= 13 && can(regex("^/([A-Za-z0-9_.-]+/)*[A-Za-z0-9_.-]+$", local.config_parameter_name)) && !can(regex("(?i)^/(aws|ssm)", local.config_parameter_name))
      error_message = "The effective config parameter name must be an absolute SSM path of at most 13 segments, without an aws or ssm prefix, and leave room for the generation ARN within the 1011-character limit for the selected partition and region."
    }
    precondition {
      condition = alltrue([for secret in concat(values(var.controller_secret_parameters), compact([
        var.database.engine == "postgres" && try(var.database.postgres.rds, null) != null ? "/${var.name}/database-password" : null,
        var.database.engine == "postgres" ? try(var.database.postgres.external.password_parameter, null) : null,
        var.database.engine == "postgres" ? try(var.database.postgres.external.ca_parameter, null) : null,
      ])) : !startswith(secret, "${local.config_parameter_name}/generations/")])
      error_message = "Controller secret parameters must not overlap the configuration generations subtree."
    }
    precondition {
      condition     = !local.network_granted || var.execution_egress != null
      error_message = "A network grant requires execution_egress."
    }
  }
}


module "network" {
  source = "../network"

  name       = var.name
  cidr_block = var.cidr_block
  nat_mode   = var.nat_mode

  # With a load balancer, clients reach it instead of the controller.
  client_ingress_cidrs      = var.load_balancer == null ? var.client_ingress_cidrs : []
  availability_zone_count   = var.network.availability_zone_count
  dynamodb_gateway_endpoint = var.database.engine == "dynamodb"
  controller_eip            = !local.group
  shared_database           = local.group
  tags                      = var.tags
}

module "storage" {
  source = "../storage"

  name                        = var.name
  cache_bucket_name           = var.cache_bucket_name
  cache_expiration_days       = var.storage.cache_expiration_days
  ca_key_deletion_window_days = var.storage.ca_key_deletion_window_days
  dynamodb_table              = var.database.engine == "dynamodb" ? { name = "${var.name}-state" } : null
  postgres_rds = var.database.engine == "postgres" && try(var.database.postgres.rds, null) != null ? {
    instance_class           = try(var.database.postgres.rds.instance_class, null)
    multi_az                 = try(var.database.postgres.rds.multi_az, null)
    storage_gib              = try(var.database.postgres.rds.storage_gib, null)
    engine_version           = try(var.database.postgres.rds.engine_version, null)
    password_version         = try(var.database.postgres.rds.password_version, null)
    vpc_id                   = module.network.vpc_id
    subnet_ids               = values(module.network.private_subnet_ids)
    client_security_group_id = module.network.controller_security_group_id
  } : null
  tags               = var.tags
  ca_signer_role_arn = module.controller.role_arn
}

locals {
  # The controller's declared memory: every budget the rendered gang.toml sets, and the defaults of
  # those it does not set, plus the unbudgeted reserve. memory.json pins the defaults to the Rust
  # constants by a test. The controller refuses to start in a task smaller than this.
  memory_defaults  = jsondecode(file("${path.module}/memory.json"))
  byte_units       = { B = 1, KiB = 1024, MiB = 1048576, GiB = 1073741824, TiB = 1099511627776 }
  bytes_of         = { for key, text in { transport = var.http2_transport_memory_budget, small = var.s3_cache_memory.small_blob_cache_bytes, upload = var.s3_cache_memory.upload_buffer_bytes } : key => tonumber(regex("^[0-9]+", text)) * local.byte_units[regex("[A-Za-z]+$", text)] }
  transport_budget = local.bytes_of.transport
  declared_memory_bytes = sum([
    local.transport_budget,
    local.memory_defaults.max_inflight_blob_bytes,
    local.memory_defaults.history_memory_budget,
    local.memory_defaults.retained_operations_memory_budget,
    local.bytes_of.small,
    local.bytes_of.upload,
    local.memory_defaults.existence_cache_bytes,
    local.memory_defaults.unbudgeted_memory_reserve,
  ])
  config_parameter_name = coalesce(var.config_parameter_name, "/${var.name}/gang.toml")
  group                 = var.database.engine != "sqlite"
  controller_shape      = local.group ? "service" : "instance"
  public_port           = module.network.public_port
  worker_port           = module.network.worker_port
  network_granted       = anytrue([for fleet in var.fleets : contains(fleet.actions.grants, "network")])
  public_subnets        = module.network.public_subnets_by_az
  protected_networks = local.network_granted && var.execution_egress != null ? concat(
    var.execution_egress.protected_networks,
    [module.network.vpc_cidr_block],
    module.network.vpc_ipv6_cidr_blocks,
    local.group ? [] : ["${module.network.controller_public_ip}/32"],
    var.load_balancer == null ? [] : [for ip in module.load_balancer[0].public_static_ips : "${ip}/32"]
  ) : []
  public_host     = var.hostname != null ? var.hostname : module.network.controller_public_dns
  worker_host     = local.group ? var.hostname : module.network.controller_private_dns
  endpoint        = local.group && var.hostname == null ? null : (local.public_port == 443 ? "https://${local.public_host}" : "https://${local.public_host}:${local.public_port}")
  worker_endpoint = local.group && var.hostname == null ? null : "grpcs://${local.worker_host}:${local.worker_port}"
  health          = jsondecode(file("${path.module}/../load-balancer/health-check.json"))

  database_secret_parameters = var.database.engine != "postgres" ? {} : merge(
    try(var.database.postgres.rds, null) != null ? {
      "database-password" = module.storage.postgres_password_parameter_name
      } : try(var.database.postgres.external, null) != null ? {
      "database-password" = var.database.postgres.external.password_parameter
    } : {},
    try(var.database.postgres.external.ca_parameter, null) != null && try(var.database.postgres.rds, null) == null ? {
      "database-ca.pem" = var.database.postgres.external.ca_parameter
    } : {}
  )

  database_postgres = var.database.engine != "postgres" ? null : try(var.database.postgres.rds, null) != null ? {
    host     = module.storage.postgres_address
    port     = module.storage.postgres_port
    database = module.storage.postgres_database
    user     = module.storage.postgres_user
    ca_file  = "/etc/gang/rds-ca-bundle.pem"
    } : {
    host     = try(var.database.postgres.external.host, null)
    port     = try(var.database.postgres.external.port, null)
    database = try(var.database.postgres.external.database, null)
    user     = try(var.database.postgres.external.user, null)
    ca_file  = try(var.database.postgres.external.ca_parameter, null) != null ? "/etc/gang/secrets/database-ca.pem" : null
  }

  gang_toml = templatefile("${path.module}/gang.toml.tftpl", {
    default_isa   = var.default_isa
    gang_settings = var.gang_settings
    deployment    = var.name
    fleets = [for fleet in var.fleets : merge(fleet, {
      action_environment  = local.node_action_environments[fleet.name]
      memory_per_instance = "${min([for type in fleet.instance_types : data.aws_ec2_instance_type.worker[type].memory_size]...)}MiB"
    })]
    network_granted                   = local.network_granted && var.execution_egress != null
    execution_egress                  = var.execution_egress
    protected_networks                = local.protected_networks
    region                            = var.region
    events_queue_url                  = var.aws_events_enabled ? aws_sqs_queue.events[0].url : null
    public_port                       = local.public_port
    worker_port                       = local.worker_port
    http2_max_connections             = var.http2_max_connections
    http2_transport_memory_budget     = var.http2_transport_memory_budget
    s3_cache_memory                   = var.s3_cache_memory
    health_port                       = var.load_balancer == null ? null : module.network.health_port
    proxy_protocol_enabled            = local.group && var.load_balancer != null
    proxy_trusted_cidrs               = local.group && var.load_balancer != null ? module.load_balancer[0].proxy_protocol_trusted_cidrs : []
    endpoint                          = local.endpoint
    endpoint_trust                    = var.load_balancer == null ? null : "system"
    worker_endpoint                   = local.worker_endpoint
    database_engine                   = var.database.engine
    database_table_name               = module.storage.dynamodb_table_name
    database_postgres                 = local.database_postgres
    leadership_renew_interval_seconds = local.group ? local.health.renew_interval_seconds : null
    controller_stop_timeout_seconds   = var.controller_stop_timeout_seconds
    leadership_call_timeout_seconds   = local.group ? local.health.call_timeout_seconds : null
    scratch_mount_point               = var.scratch_mount_point
    workload_token_audience           = var.workload_token_audience
    client_token_providers            = var.client_token_providers
    fleet_tag_key                     = var.fleet_tag_key
    cache_bucket_name                 = module.storage.cache_bucket_name
    cache_compression                 = var.storage.cache_compression
    ca_key_alias                      = module.storage.ca_key_alias
    trust_domain                      = var.trust_domain
    issuer_url                        = module.worker_fleet.issuer_url
    worker_role_arn                   = module.worker_fleet.role_arn
    extra_config_toml                 = var.extra_config_toml
  })

  # Controllers read the password file only at boot, so rotation must replace the task.
  controller_config_digest = sha256(join("\n", compact([
    local.gang_toml,
    try("password_version=${var.database.postgres.rds.password_version}", null),
  ])))
}


resource "terraform_data" "config_generation" {
  triggers_replace = sha256(local.gang_toml)

  lifecycle {
    precondition {
      condition     = var.release_tag == null || var.release_tag == local.module_release_tag
      error_message = "release_tag ${coalesce(var.release_tag, local.module_release_tag)} does not match this deployment module's release ${local.module_release_tag}. Upgrade the deployment module and all controller and worker images together."
    }
    precondition {
      condition     = var.release_tag != null || (var.controller_image_digest == null && length(var.images) == 0 && alltrue([for fleet in var.fleets : fleet.image == null]))
      error_message = "Set release_tag to ${local.module_release_tag} to declare the release of controller_image_digest, images, or fleets[].image overrides. Omit release_tag only for images resolved by the module."
    }
  }
}

resource "aws_ssm_parameter" "config_generation" {
  name      = "${local.config_parameter_name}/generations/${terraform_data.config_generation.id}"
  type      = "String"
  tier      = "Intelligent-Tiering"
  value     = local.gang_toml
  overwrite = false
  tags      = merge(var.tags, { Name = "${var.name}-config-generation" })

  lifecycle {
    # Each publication identity requires a new immutable parameter.
    replace_triggered_by = [terraform_data.config_generation]
    destroy              = false
  }
}

locals {
  config_parameter_arns = ["arn:${data.aws_partition.this.partition}:ssm:${var.region}:${data.aws_caller_identity.this.account_id}:parameter${local.config_parameter_name}/generations/*"]
}

module "controller" {
  source = "../controller"

  name                          = "${var.name}-controller"
  shape                         = local.controller_shape
  ecs_migration_phase           = var.ecs_migration_phase
  controller_count              = var.controller_count
  subnet_ids                    = values(module.network.private_subnet_ids)
  target_groups                 = local.group && var.load_balancer != null ? module.load_balancer[0].target_groups : {}
  config_digest                 = local.group ? local.controller_config_digest : null
  dynamodb_table_arn            = module.storage.dynamodb_table_arn
  ami_id                        = local.group ? null : local.node_ami_ids["controller"]
  controller_image_digest       = var.controller_image_digest
  stop_timeout_seconds          = var.controller_stop_timeout_seconds
  instance_type                 = var.controller_instance_type
  root_volume_gib               = var.controller_root_volume_gib
  state_volume_gib              = var.controller_state_volume_gib
  subnet_id                     = local.group ? null : module.network.public_subnet_ids[0]
  private_ip                    = local.group ? null : module.network.controller_private_ip
  security_group_id             = module.network.controller_security_group_id
  eip_allocation_id             = local.group ? null : module.network.controller_eip_allocation_id
  config_parameter_reference    = "${aws_ssm_parameter.config_generation.name}:1"
  declared_memory_bytes         = local.declared_memory_bytes
  config_parameter_arns         = local.config_parameter_arns
  logs                          = var.controller_logs
  cache_bucket_arn              = module.storage.cache_bucket_arn
  ca_key_arn                    = module.storage.ca_key_arn
  events_queue_arn              = var.aws_events_enabled ? aws_sqs_queue.events[0].arn : null
  worker_fleet_names            = module.worker_fleet.declared_asg_names
  secret_parameters             = merge(var.controller_secret_parameters, local.database_secret_parameters)
  secret_parameters_kms_key_arn = var.controller_secret_parameters_kms_key_arn
  tags                          = var.tags
  iam_name_prefix               = var.iam_name_prefix
  iam_permissions_boundary_arn  = var.iam_permissions_boundary_arn

  worker_fleet_tag = {
    key    = var.fleet_tag_key
    values = toset([for fleet in var.fleets : fleet.name])
  }
}

output "controller_config_digest" {
  description = "Controller service configuration digest used to create a task revision, or null for a single instance."
  value       = module.controller.config_digest
}

module "load_balancer" {
  count  = var.load_balancer == null ? 0 : 1
  source = "../load-balancer"

  name                           = var.name
  vpc_id                         = module.network.vpc_id
  shared_database                = local.group
  public_subnet_ids              = module.network.public_subnet_ids
  public_subnets_by_az           = local.public_subnets
  static_public_ips              = local.network_granted
  private_subnet_ids             = values(module.network.private_subnet_ids)
  worker_security_group_id       = module.network.worker_security_group_id
  workers_port                   = local.worker_port
  health_port                    = module.network.health_port
  subnet_id                      = module.network.public_subnet_ids[0]
  hostname                       = var.hostname
  port                           = local.public_port
  client_ingress_cidrs           = var.client_ingress_cidrs
  controller_security_group_id   = module.network.controller_security_group_id
  controller_instance_id         = local.group ? null : module.controller.instance_id
  controller_private_ip          = local.group ? null : module.network.controller_private_ip
  ssl_policy                     = var.load_balancer.ssl_policy
  certificate_validation_timeout = var.load_balancer.certificate_validation_timeout
  tags                           = var.tags
}


locals {
  worker_rollout_alarm_reasons = {
    drain_stalled    = "A replacement worker has not finished draining within max_drain_wait. Find the affected instance in the controller logs or /v1/state."
    unbound_worker   = "A stale draining worker remains connected after its role-only certificate expired plus the 30-second reconnect grace. Check certificate enrollment for the affected instance."
    removal_stalled  = "The provider still lists an acknowledged retirement after max_drain_wait. Find the affected instance in the controller logs or /v1/state."
    rollout_deadline = "The fleet still has stale workers after its absolute rollout deadline. Read Gang /v1/state for progress."
    surge_disabled   = "The fleet has stale workers but the rollout surge budget is zero. Check scaling.max_cordons."
  }
}

resource "aws_cloudwatch_metric_alarm" "worker_rollout" {
  for_each = {
    for dimensions in setproduct([for fleet in var.fleets : fleet.name], keys(local.worker_rollout_alarm_reasons)) :
    "${dimensions[0]}/${dimensions[1]}" => { fleet = dimensions[0], reason = dimensions[1] }
  }
  alarm_name          = "${var.name}-${each.value.fleet}-worker-rollout-${each.value.reason}"
  alarm_description   = local.worker_rollout_alarm_reasons[each.value.reason]
  namespace           = "Gang/${var.name}"
  metric_name         = "gang.control.worker.rollout_stalled"
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "missing"
  dimensions          = each.value
  tags                = var.tags
}

module "worker_fleet" {
  source = "../worker-fleet"

  name_prefix                             = "${var.name}-worker"
  controller_allows_worker_generation     = module.controller.allows_worker_generation
  subnet_ids                              = module.network.private_subnet_ids
  security_group_id                       = module.network.worker_security_group_id
  cache_bucket_arn                        = module.storage.cache_bucket_arn
  ca_key_arn                              = module.storage.ca_key_arn
  workload_token_audience                 = var.workload_token_audience
  fleet_tag_key                           = var.fleet_tag_key
  config_parameter_reference              = "${aws_ssm_parameter.config_generation.name}:1"
  config_parameter_arns                   = local.config_parameter_arns
  logs                                    = var.worker_logs
  tags                                    = var.tags
  iam_name_prefix                         = var.iam_name_prefix
  iam_permissions_boundary_arn            = var.iam_permissions_boundary_arn
  manage_outbound_web_identity_federation = var.manage_outbound_web_identity_federation

  fleets = [
    for fleet in var.fleets : {
      name                       = fleet.name
      capacity                   = fleet.capacity
      ami_id                     = local.node_ami_ids[fleet.name]
      instance_types             = fleet.instance_types
      minimum_availability_zones = fleet.minimum_availability_zones
      spot_allocation_strategy   = fleet.spot_allocation_strategy
      max_instances              = fleet.max_instances
      root_volume_gib            = fleet.root_volume_gib
      scratch_volume_gib         = fleet.scratch_volume_gib
      warm_pool_size             = fleet.warm_pool_size
      fallback                   = fleet.fallback == null ? null : {}
    }
  ]
}

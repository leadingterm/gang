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
      condition     = local.upload_bytes >= local.required_upload_bytes
      error_message = "s3_cache_tuning.upload_buffer_bytes must fund the largest upload the controller makes with this tuning (see memory.json), or the controller refuses to start: raise it or lower multipart_max_concurrent_uploads or single_put_max."
    }
    precondition {
      condition     = !local.network_granted || var.execution_egress != null
      error_message = "A network grant requires execution_egress."
    }
    precondition {
      condition     = !anytrue(local.multiline_string)
      error_message = "extra_config_toml cannot contain multi-line strings (\"\"\" or '''): write each string on one line with \\n escapes."
    }
    precondition {
      condition     = !anytrue(local.unclosed_value)
      error_message = "A key's array or inline table must close on its own line: write the value on one line. The line classifier cannot follow a value across lines; brackets inside quotes or comments are ignored."
    }
    precondition {
      condition     = !anytrue(local.quoted_unsafe)
      error_message = "A quoted key segment cannot contain '.': the classifier splits keys on '.'. Use an unquoted key or a table header without the dot."
    }
    precondition {
      condition     = !anytrue(local.unclassifiable)
      error_message = "Every extra_config_toml line must be a [table] header, a key = value line, a comment or blank."
    }
    precondition {
      condition     = !local.extra_defines_fleets
      error_message = "extra_config_toml cannot define [fleets] tables: fleets come from var.fleets."
    }
    precondition {
      condition     = length(local.disk_shortfalls) == 0
      error_message = "A worker refuses to enroll on an instance type that cannot give its fleet's disk_per_instance: ${join("; ", [for name, types in local.disk_shortfalls : "fleet ${name} needs ${var.fleets[index(var.fleets[*].name, name)].disk_per_instance}, but ${join(", ", types)}"])}. Lower disk_per_instance or drop the type; a type with instance storage ignores scratch_volume_gib, which only EBS-only types use."
    }
    precondition {
      condition     = length(local.heterogeneous_fleets) == 0
      error_message = "Every instance type of a fleet must have the same vCPU count and memory (ADR-69); ${join("; ", [for name, types in local.heterogeneous_fleets : "fleet ${name} mixes ${join(", ", types)}"])}."
    }
  }
}

locals {
  # Fleets are homogeneous like GKE node pools: one size per fleet, so a fitted action fits any
  # worker the fleet launches.
  worker_type_sizes = {
    for type, info in data.aws_ec2_instance_type.worker : type => "${info.default_vcpus} vCPU/${info.memory_size} MiB"
  }
  # What a worker leaves its actions on a type: the scratch it adopts less the fast CAS's share of
  # it (`fast_cas_budget`). gang-scratch adopts a type's instance-store NVMe disks (decimal GB)
  # whenever it has any, whatever scratch_volume_gib says, and the fleet's EBS volume only on a type
  # without them (the rule worker-fleet checks). The sizes are raw, before the filesystem's
  # overhead, so a type this rejects can never work and one it accepts may still fall short. The
  # share is the worker's default (worker-defaults.json, pinned to the Rust constant by a test)
  # unless extra_config_toml sets worker.fast_cas_percent. The key is placed by the same header/key
  # classification as `key_paths` below, repeated over extra_config_toml alone: `key_paths` classifies
  # the rendered gang.toml, which holds values known only after an apply (the worker role, the issuer)
  # on a first plan, so a precondition on it would wait for the apply, and this one must fail the plan.
  worker_defaults = jsondecode(file("${path.module}/worker-defaults.json"))
  # The names of the metrics the controller exports; a test pins them to the Rust constants.
  metrics          = jsondecode(file("${path.module}/metrics.json"))
  extra_lines      = split("\n", var.extra_config_toml)
  extra_headers    = [for line in local.extra_lines : try(replace(regex("^\\s*\\[\\[?\\s*([A-Za-z0-9_.\"-]+)\\s*\\]\\]?\\s*(?:#.*)?$", line)[0], "\"", ""), null)]
  extra_keys       = [for line in local.extra_lines : try(replace(regex("^\\s*([A-Za-z0-9_.\"-]+)\\s*=", line)[0], "\"", ""), null)]
  extra_tables     = [for i in range(length(local.extra_lines)) : try(local.extra_headers[max([for j, header in local.extra_headers : j if header != null && j <= i]...)], null)]
  extra_fast_cas   = [for i in range(length(local.extra_lines)) : local.extra_lines[i] if local.extra_keys[i] != null && join(".", compact([local.extra_tables[i], local.extra_keys[i]])) == "worker.fast_cas_percent"]
  fast_cas_percent = length(local.extra_fast_cas) == 0 ? local.worker_defaults.fast_cas_percent : tonumber(regex("=\\s*([0-9]+)", local.extra_fast_cas[0])[0])
  disk_units       = { B = 1, KiB = 1024, MiB = 1048576, GiB = 1073741824, TiB = 1099511627776 }
  fleet_disk_bytes = {
    for fleet in var.fleets : fleet.name =>
    tonumber(regex("^([0-9]+)([A-Za-z]+)$", fleet.disk_per_instance)[0]) * local.disk_units[regex("^([0-9]+)([A-Za-z]+)$", fleet.disk_per_instance)[1]]
  }
  type_has_instance_store = {
    for type, info in data.aws_ec2_instance_type.worker : type => (
      info.instance_storage_supported && info.hypervisor == "nitro" && length(info.instance_disks) > 0 &&
      alltrue([for disk in info.instance_disks : disk.type == "ssd"])
    )
  }
  scratch_bytes = {
    for fleet in var.fleets : fleet.name => {
      for type in fleet.instance_types : type => (
        local.type_has_instance_store[type] ?
        sum([for disk in data.aws_ec2_instance_type.worker[type].instance_disks : disk.count * disk.size * 1000000000]) :
        (fleet.scratch_volume_gib == null ? 0 : fleet.scratch_volume_gib * 1073741824)
      )
    }
  }
  available_bytes = {
    for fleet, types in local.scratch_bytes : fleet => { for type, bytes in types : type => floor(bytes * (100 - local.fast_cas_percent) / 100) }
  }
  disk_shortfalls = {
    for fleet in var.fleets : fleet.name => [
      for type in fleet.instance_types :
      "${type} leaves at most ${floor(local.available_bytes[fleet.name][type] / 1073741824)}GiB (${local.type_has_instance_store[type] ? "its instance store" : "scratch_volume_gib"} less the fast CAS's ${local.fast_cas_percent}%)"
      if local.available_bytes[fleet.name][type] < local.fleet_disk_bytes[fleet.name]
    ]
    if anytrue([for type in fleet.instance_types : local.available_bytes[fleet.name][type] < local.fleet_disk_bytes[fleet.name]])
  }
  heterogeneous_fleets = {
    for fleet in var.fleets : fleet.name => [for type in fleet.instance_types : "${type} (${local.worker_type_sizes[type]})"]
    if length(distinct([for type in fleet.instance_types : local.worker_type_sizes[type]])) > 1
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
  # those it does not set, plus the unbudgeted reserve. memory.json pins the defaults and the
  # existence cache's layout to the Rust constants by tests. The controller refuses to start in a
  # task smaller than this.
  memory_defaults = jsondecode(file("${path.module}/memory.json"))
  byte_units      = { B = 1, KiB = 1024, MiB = 1048576, GiB = 1073741824, TiB = 1099511627776 }
  size_bytes = { for text in distinct(compact([
    var.http2_transport_memory_budget,
    var.s3_cache_tuning.small_blob_cache_bytes,
    var.s3_cache_tuning.upload_buffer_bytes,
    var.s3_cache_tuning.single_put_max,
    var.s3_cache_tuning.small_blob_max_bytes,
  ])) : text => tonumber(regex("^[0-9]+", text)) * local.byte_units[regex("[A-Za-z]+$", text)] }
  transport_budget = local.size_bytes[var.http2_transport_memory_budget]
  small_blob_bytes = var.s3_cache_tuning.small_blob_cache_bytes == null ? local.memory_defaults.small_blob_cache_bytes : local.size_bytes[var.s3_cache_tuning.small_blob_cache_bytes]
  upload_bytes     = var.s3_cache_tuning.upload_buffer_bytes == null ? local.memory_defaults.upload_buffer_bytes : local.size_bytes[var.s3_cache_tuning.upload_buffer_bytes]
  # An existence cache of c entries holds c nodes and a table of next_pow2(floor(c * 8 / 7)) buckets,
  # at least 4, and 8 from 4 entries up (hashbrown, behind lru).
  existence_entries = coalesce(var.s3_cache_tuning.existence_cache_entries, local.memory_defaults.existence_cache_entries)
  existence_buckets = local.existence_entries < 4 ? 4 : local.existence_entries < 8 ? 8 : min([for e in range(3, 63) : pow(2, e) if pow(2, e) >= floor(local.existence_entries * 8 / 7)]...)
  existence_bytes   = local.existence_entries * local.memory_defaults.existence_node_bytes + local.existence_buckets * local.memory_defaults.existence_bucket_bytes
  # The largest share one S3 upload asks for at once, as the controller computes it when it parses
  # [cache.s3.tuning] (S3Tuning::minimum_upload_buffer_bytes): content-defined chunks, with the
  # chunker, the chunks awaiting upload with their zstd copies and contexts, and the bookkeeping of
  # a manifest of the most entries; or a blob in parts, with its sample, streaming compressor, two
  # parts and the list of completed parts; or a small blob, with its collection buffer. The constants
  # are pinned to the Rust ones by tests.
  upload_limits        = local.memory_defaults.upload
  single_put_max       = var.s3_cache_tuning.single_put_max == null ? local.memory_defaults.single_put_max : local.size_bytes[var.s3_cache_tuning.single_put_max]
  upload_queued_chunks = coalesce(var.s3_cache_tuning.multipart_max_concurrent_uploads, local.memory_defaults.multipart_max_concurrent_uploads) + 1
  manifest_entries     = floor(local.upload_limits.max_manifest_bytes / local.upload_limits.manifest_entry_bytes)
  manifest_buckets     = min([for e in range(3, 63) : pow(2, e) if pow(2, e) >= floor(local.manifest_entries * 8 / 7)]...)
  chunk_bound          = local.upload_limits.max_chunk_bytes + floor(local.upload_limits.max_chunk_bytes / 256)
  chunked_upload_bytes = (
    2 * local.upload_limits.max_chunk_bytes +
    2 * local.upload_queued_chunks * local.upload_limits.max_chunk_bytes +
    local.upload_queued_chunks * (local.chunk_bound + local.upload_limits.one_shot_zstd_context_bytes) +
    local.manifest_entries * local.upload_limits.manifest_vec_entry_bytes +
    local.manifest_buckets * (local.upload_limits.set_bucket_bytes + local.upload_limits.map_bucket_bytes) +
    local.manifest_entries * local.upload_limits.manifest_entry_bytes + 20
  )
  # The shares of the blob of the most parts whose plain parts are `single_put_max`, each rounded
  # up to the budget's unit, as S3Tuning::minimum_upload_buffer_bytes does: its compressed parts
  # are what zstd can make of that many bytes at worst (ZSTD_COMPRESSBOUND), divided by the part count.
  upload_unit            = local.upload_limits.unit_bytes
  capped_blob            = local.single_put_max * local.upload_limits.max_parts
  capped_blob_bound      = local.capped_blob + floor(local.capped_blob / 256)
  compressed_part        = ceil(min(max(ceil(local.capped_blob_bound / local.upload_limits.max_parts), local.single_put_max), local.upload_limits.max_part_bytes) / local.upload_unit) * local.upload_unit
  plain_part             = ceil(min(local.single_put_max, local.upload_limits.max_part_bytes) / local.upload_unit) * local.upload_unit
  part_list              = ceil(local.upload_limits.max_parts * local.upload_limits.completed_part_bytes / local.upload_unit) * local.upload_unit
  sampled_upload_bytes   = ceil(local.single_put_max / local.upload_unit) * local.upload_unit + local.upload_limits.stream_zstd_context_bytes + 2 * local.compressed_part + local.part_list
  multipart_upload_bytes = 2 * local.plain_part + local.part_list
  small_blob_max         = min(var.s3_cache_tuning.small_blob_max_bytes == null ? local.memory_defaults.small_blob_max_bytes : local.size_bytes[var.s3_cache_tuning.small_blob_max_bytes], local.single_put_max)
  # ZSTD_COMPRESSBOUND, which adds a term below 128 KiB.
  small_blob_bound        = local.small_blob_max + floor(local.small_blob_max / 256) + (local.small_blob_max < 131072 ? floor((131072 - local.small_blob_max) / 2048) : 0)
  small_blob_upload_bytes = 2 * local.small_blob_max + local.small_blob_bound + local.upload_limits.one_shot_zstd_context_bytes
  required_upload_bytes   = max(local.chunked_upload_bytes, local.sampled_upload_bytes, local.multipart_upload_bytes, local.small_blob_upload_bytes)
  declared_memory_bytes = sum([
    local.transport_budget,
    local.memory_defaults.max_inflight_blob_bytes,
    local.memory_defaults.history_memory_budget,
    local.memory_defaults.retained_operations_memory_budget,
    local.small_blob_bytes,
    local.upload_bytes,
    local.existence_bytes,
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
    s3_cache_tuning                   = var.s3_cache_tuning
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

# Workers read only the configuration paths in config-readers.json, so their launch templates pin the
# generation that holds those bytes rather than the controller's newest generation.
locals {
  readers        = jsondecode(file("${path.module}/config-readers.json"))
  worker_reads   = local.readers.worker_reads
  worker_present = local.readers.worker_present
  config_lines   = split("\n", local.gang_toml)
  line_count     = length(local.config_lines)
}

locals {
  # A header line names its table and a key line names its path; quotes are not part of a key.
  header_paths = [for line in local.config_lines : try(replace(regex("^\\s*\\[\\[?\\s*([A-Za-z0-9_.\"-]+)\\s*\\]\\]?\\s*(?:#.*)?$", line)[0], "\"", ""), null)]
  key_names    = [for line in local.config_lines : try(replace(regex("^\\s*([A-Za-z0-9_.\"-]+)\\s*=", line)[0], "\"", ""), null)]

  # A key is qualified by the table in effect at its line, which is the nearest header above it.
  table_paths = [for i in range(local.line_count) : try(local.header_paths[max([for j, header in local.header_paths : j if header != null && j <= i]...)], null)]
  key_paths   = [for i in range(local.line_count) : local.key_names[i] == null ? null : join(".", compact([local.table_paths[i], local.key_names[i]]))]
  own_paths   = [for i in range(local.line_count) : local.header_paths[i] != null ? local.header_paths[i] : local.key_paths[i]]

  # Blank and comment-only lines have no path, so they are never hashed and never anchor a path. A trailing comment
  # stays part of its key line and is hashed with it. Validation below rejects every other shape the classifier
  # cannot place, so a line either has its own path or is a blank or comment line.
  line_paths = [for path in local.own_paths : path == null ? "" : path]

  # A path is worker-read when it is a read, lies below one, or is an ancestor of one. The ancestor case hashes an
  # inline table whose members are worker-read leaves: its value is one key line, so it is hashed whole.
  path_under_read = [for path in local.line_paths : anytrue([for read in local.worker_reads : path == read || startswith(path, "${read}.")])]
  # A presence-significant key (an inline table whose path is listed in worker_present) is hashed like a read.
  worker_key_line = [for i in range(local.line_count) : local.key_names[i] != null && (local.path_under_read[i] || contains(local.worker_present, local.line_paths[i]) || anytrue([for read in local.worker_reads : startswith(read, "${local.line_paths[i]}.")]))]

  # A table header is hashed when a worker-read key is rendered under it, within the same scope: the same fleet block
  # for a fleet table, the shared text otherwise. So a table in one fleet block never pulls in another fleet's keys.
  # No fixture exercises the fleet-ordinal condition today: every fleet renders [fleets.options] with capacity. It only
  # prevents over-coverage.
  # A presence-significant table is hashed even when empty. Only rendered keys count: a controller-only table stays out.
  header_name = [for path in local.header_paths : path == null ? "" : path]
  header_kept = [for i in range(local.line_count) : local.header_paths[i] != null && (contains(local.worker_present, local.header_name[i]) || anytrue([for j in range(local.line_count) : local.worker_key_line[j] && startswith(local.line_paths[j], "${local.header_name[i]}.") && (!local.in_fleets[i] || local.fleet_ordinals[j] == local.fleet_ordinals[i])]))]

  worker_read = [for i in range(local.line_count) : local.header_kept[i] || local.path_under_read[i] || local.worker_key_line[i]]
  in_fleets   = [for path in local.line_paths : path == "fleets" || startswith(path, "fleets.")]

  # `[[fleets]]` headers open the blocks of var.fleets in order: gang.toml.tftpl renders them that way.
  fleet_ordinals = [for i in range(local.line_count) : length([for header in slice(local.header_paths, 0, i + 1) : header if header == "fleets"]) - 1]

  shared_worker_toml = join("\n", [for i in range(local.line_count) : local.config_lines[i] if local.worker_read[i] && !local.in_fleets[i]])
  fleet_worker_toml = [for k in range(length(var.fleets)) : join("\n", [
    for i in range(local.line_count) : local.config_lines[i] if local.worker_read[i] && local.in_fleets[i] && local.fleet_ordinals[i] == k
  ])]
}

# Shapes the line classifier cannot place safely. Each list is checked by a precondition on terraform_data.input_checks.
locals {
  blank_or_comment = [for line in local.config_lines : trimspace(line) == "" || startswith(trimspace(line), "#")]

  multiline_string = [for line in local.config_lines : strcontains(line, "\"\"\"") || strcontains(line, "'''")]

  # Strings and comments are removed left to right, so a quote inside a comment and a `#` inside a string both
  # behave as TOML does. Double-quoted strings honour backslash escapes; single-quoted strings are literal.
  bracket_text   = [for line in local.config_lines : replace(line, "/(?:\"(?:[^\"\\\\]|\\\\.)*\"|'[^']*'|#.*$)/", "")]
  unclosed_value = [for i in range(local.line_count) : local.key_names[i] != null && length(regexall("[\\[{]", local.bracket_text[i])) != length(regexall("[\\]}]", local.bracket_text[i]))]

  # A dot inside a quoted key segment would be read as a path separator. Whitespace in a quoted key is already
  # unclassifiable, so it is not checked here.
  quoted_unsafe = [for i in range(local.line_count) : !local.blank_or_comment[i] && can(regex("\"[^\"]*\\.[^\"]*\"", regex("^[^=]*", local.config_lines[i])))]

  unclassifiable = [for i in range(local.line_count) : !local.blank_or_comment[i] && local.header_paths[i] == null && local.key_names[i] == null]

  # `[[fleets]]` in extra_config_toml would add a fleet ordinal beyond var.fleets, and its worker bytes would drop out of every digest.
  # A composite value above a worker-read path is hashed whole as one key line, so it needs no rejection.
  extra_defines_fleets = can(regex("(?m)^\\s*\\[\\[?\\s*\"?fleets\"?\\s*[\\].]", var.extra_config_toml))
}

# Each fleet's worker generation is a pointer to the controller generation in effect when the bytes that fleet
# reads last changed: the shared worker-read lines plus its own block. Release is part of the digest so a worker
# never boots a generation written by another release.
locals {
  worker_generation_triggers = { for k, fleet in var.fleets : fleet.name => sha256(join("\n", [
    local.module_release_tag, local.shared_worker_toml, local.fleet_worker_toml[k],
  ])) }
}

resource "terraform_data" "worker_generation" {
  for_each         = local.worker_generation_triggers
  triggers_replace = each.value
  input            = aws_ssm_parameter.config_generation.name

  lifecycle {
    ignore_changes = [input]
  }
}

locals {
  config_parameter_arns = ["arn:${data.aws_partition.this.partition}:ssm:${var.region}:${data.aws_caller_identity.this.account_id}:parameter${local.config_parameter_name}/generations/*"]
}

module "controller" {
  source = "../controller"

  name                          = "${var.name}-controller"
  shape                         = local.controller_shape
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
  metric_name         = local.metrics.rollout_stalled
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "missing"
  dimensions          = each.value
  tags                = var.tags
}

resource "aws_cloudwatch_metric_alarm" "worker_rollout_generation" {
  for_each            = toset([for fleet in var.fleets : fleet.name])
  alarm_name          = "${var.name}-${each.key}-worker-rollout-generation_unknown"
  alarm_description   = "The controller could not determine the fleet's target launch generation for a whole minute, so rollout_deadline and surge_disabled are not evaluated. Check the fleet's launch template versions in /v1/state."
  namespace           = "Gang/${var.name}"
  metric_name         = local.metrics.rollout_generation_known
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "LessThanThreshold"
  treat_missing_data  = "breaching"
  dimensions          = { fleet = each.key }
  tags                = var.tags
}

# A fleet's instances that end without a worker ever registering on them: a bad image, a bad
# configuration or a type that cannot hold the fleet's disk. This alarm is for a fleet the startup
# hold does not hold because a worker of its generation serves; the hold throttles a fleet that
# never works to about one instance an hour, which worker_startup_hold alarms instead. Threshold:
# the production loop (r5d among r8id and r6idn) launched 2,196 r5d instances in 289 hours, 89 of
# those hours with at least one, 18 in the median such hour; counting by clock hour, 85% of the
# 89 had three or more and 76% five or more, so three catches the loop in more of its hours. A
# healthy fleet sees under one an hour (a Spot reclaim before boot, a host fault). The alarm fires
# when the hour closes, so within about an hour of the third failure.
resource "aws_cloudwatch_metric_alarm" "worker_start_failures" {
  for_each            = toset([for fleet in var.fleets : fleet.name])
  alarm_name          = "${var.name}-${each.key}-worker-start-failures"
  alarm_description   = "Three or more of the fleet's instances ended within an hour without a worker ever registering on them. Read the exitedEarly events and the fleet's startupHold in /v1/state: they name the instance type, and a type that cannot hold disk_per_instance is the usual cause."
  namespace           = "Gang/${var.name}"
  metric_name         = local.metrics.start_failures
  statistic           = "Sum"
  period              = 3600
  evaluation_periods  = 1
  threshold           = 3
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  dimensions          = { fleet = each.key }
  tags                = var.tags
}

# A fleet held by the startup hold: two or more consecutive failed attempts to start a worker with
# no worker of its target generation serving. The hold keeps the failure rate near one an hour, so
# the counter above cannot alarm a held fleet; the strikes gauge is sampled on every pass, so a
# silent controller is the rollout-generation alarm's to report, and missing data is not breaching.
resource "aws_cloudwatch_metric_alarm" "worker_startup_hold" {
  for_each            = toset([for fleet in var.fleets : fleet.name])
  alarm_name          = "${var.name}-${each.key}-worker-startup-hold"
  alarm_description   = "The fleet is held: two or more consecutive attempts to start a worker failed and no worker of its launch generation serves, so it buys one probe instance per hold instead of its demand. Read startupHold in /v1/state; the instance type, the image and the worker configuration are the usual causes."
  namespace           = "Gang/${var.name}"
  metric_name         = local.metrics.startup_strikes
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 2
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  dimensions          = { fleet = each.key }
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
      config_parameter_reference = "${terraform_data.worker_generation[fleet.name].output}:1"
      fallback                   = fleet.fallback == null ? null : {}
    }
  ]
}

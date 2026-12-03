override_data {
  target = module.gang.data.aws_ec2_instance_type.controller
  values = { supported_architectures = ["arm64"], boot_modes = ["uefi"] }
}

override_data {
  target = module.gang.module.controller.data.aws_ec2_instance_type.this
  values = { supported_architectures = ["arm64"], boot_modes = ["uefi"], burstable_performance_supported = true, default_vcpus = 2, memory_size = 8192 }
}

mock_provider "aws" {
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
      instance_types = ["m8id.4xlarge", "m8id.4xlarge", "m8id.4xlarge", "m7gd.4xlarge", "m7gd.4xlarge", "m7gd.4xlarge"]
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

  mock_resource "aws_eip" {
    defaults = {
      public_ip = "203.0.113.10"
    }
  }

  mock_resource "aws_lb" {
    defaults = {
      arn      = "arn:aws:elasticloadbalancing:eu-north-1:000000000000:loadbalancer/net/gang/0000000000000000"
      dns_name = "gang-0000000000.elb.eu-north-1.amazonaws.com"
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
  target = module.gang.data.aws_ami.image
  values = {
    name             = "gang-x86_64-aaaaaaaaaaaaaaaa"
    boot_mode        = "uefi"
    tags             = { "ec2:SharedTag/ImageSha256" = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "ec2:SharedTag/ActionEnvironment" = "0000000000000000000000000000000000000000000000000000000000000000" }
    deprecation_time = ""
  }
}

override_resource {
  target = module.gang.module.worker_fleet.module.instance_role.aws_iam_instance_profile.this
  values = {
    arn = "arn:aws:iam::000000000000:instance-profile/gang-worker"
  }
}

override_resource {
  target = module.gang.module.worker_fleet.module.instance_role.aws_iam_role.this
  values = {
    arn = "arn:aws:iam::000000000000:role/gang-worker"
  }
}

override_resource {
  target = module.gang.module.controller.module.instance_role.aws_iam_role.this
  values = {
    arn = "arn:aws:iam::000000000000:role/example-gang-controller"
  }
}

override_resource {
  target = module.gang.module.controller.module.instance_role.aws_iam_instance_profile.this
  values = {
    arn = "arn:aws:iam::000000000000:instance-profile/example-gang-controller"
  }
}

override_data {
  target = module.gang.module.storage.data.aws_iam_policy_document.ca_key
  values = {
    json = "{}"
  }
}

run "plans_the_example_deployment" {
  # Rendering and graph assertions need no apply or teardown of protected controller state.
  command = plan

  assert {
    condition     = output.gang.endpoint == "https://gang.example.com"
    error_message = "The example endpoint must be the example hostname over https."
  }

  assert {
    condition     = output.gang.load_balancer_dns_name != null
    error_message = "The example must expose a load balancer DNS name."
  }

  assert {
    condition     = can(regex("controller_image_digest[[:space:]]*=[[:space:]]*\"sha256:[0-9a-f]{64}\"", file("${path.module}/main.tf")))
    error_message = "The example caller must pin its controller image by digest."
  }

  assert {
    condition     = can(regex("(?m)^ +release_tag += \"v[0-9]+\\.[0-9]+\\.[0-9]+\"$", file("${path.module}/main.tf")))
    error_message = "The example caller must explicitly pin the release of its controller image."
  }

  assert {
    condition     = strcontains(output.gang.gang_toml, "[[server.roles]]")
    error_message = "gang.toml must carry the administrator role from extra_config_toml."
  }

  assert {
    condition     = trimspace(output.gang.gang_toml) == trimspace(file("${path.module}/../../../../configs/gang.aws.toml"))
    error_message = "The rendered gang.toml must equal configs/gang.aws.toml; regenerate the file from the example test output when the template changes."
  }

  assert {
    condition     = !strcontains(output.gang.gang_toml, "standby_routability_delay") && !strcontains(output.gang.gang_toml, "[server.leadership]")
    error_message = "The checked-in SQLite example must retain the default zero standby delay."
  }

  assert {
    condition     = strcontains(output.gang.gang_toml, "[authentication.clients.token]\nproviders = [\"google\",\"github-actions\"]")
    error_message = "gang.toml must list the example client token providers."
  }
}

run "dashboard_login_reads_its_secret_from_a_file" {
  command = plan

  assert {
    condition     = can(regex("(?m)^\\[dashboard\\.login\\]\\n(?:[^\\[\\n][^\\n]*\\n)*client_secret_file = \"/etc/gang/secrets/dashboard-client-secret\"$", output.gang.gang_toml))
    error_message = "gang.toml must reference the dashboard client secret file inside the [dashboard.login] table."
  }

  assert {
    condition     = length(regexall("GOCSPX", output.gang.gang_toml)) == 1 && can(regex("(?m)^\\[identity\\.providers\\.google\\.oidc\\.login\\]\\n(?:#[^\\n]*\\n)?client_secret = \"GOCSPX-example\"$", output.gang.gang_toml))
    error_message = "gang.toml must carry the GOCSPX native-app secret only inside the [identity.providers.google.oidc.login] table."
  }
}

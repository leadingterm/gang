data "aws_caller_identity" "this" {}

locals {
  secret_parameter_arns = [for name in values(var.secret_parameters) : "arn:${data.aws_partition.this.partition}:ssm:${data.aws_region.this.region}:${data.aws_caller_identity.this.account_id}:parameter${name}"]
  worker_instance_arn   = "arn:${data.aws_partition.this.partition}:ec2:${data.aws_region.this.region}:${data.aws_caller_identity.this.account_id}:instance/*"
}

data "aws_iam_policy_document" "this" {
  dynamic "statement" {
    for_each = local.instance_shape ? [aws_cloudwatch_log_group.controller.arn] : []
    content {
      sid       = "WriteControllerLogs"
      effect    = "Allow"
      actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
      resources = ["${statement.value}:log-stream:*"]
    }
  }

  # Sign certificates and read the public key with the CA key only.
  statement {
    sid       = "CaSigningKey"
    effect    = "Allow"
    actions   = ["kms:Sign", "kms:GetPublicKey", "kms:DescribeKey"]
    resources = [var.ca_key_arn]
  }

  # Object-level actions apply to keys inside the bucket only.
  dynamic "statement" {
    for_each = var.cache_bucket_arn == null ? [] : [var.cache_bucket_arn]
    content {
      sid    = "CacheObjects"
      effect = "Allow"
      actions = [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts",
      ]
      resources = ["${statement.value}/*"]
    }
  }

  dynamic "statement" {
    for_each = var.cache_bucket_arn == null ? [] : [var.cache_bucket_arn]
    content {
      sid       = "CacheBucket"
      effect    = "Allow"
      actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
      resources = [statement.value]
    }
  }

  # GetMetricData does not support resource-level scoping.
  dynamic "statement" {
    for_each = var.cache_bucket_arn == null ? [] : [var.cache_bucket_arn]
    content {
      sid       = "CacheStorageMetrics"
      effect    = "Allow"
      actions   = ["cloudwatch:GetMetricData"]
      resources = ["*"]
    }
  }

  # Describing Auto Scaling groups does not support resource-level scoping.
  statement {
    sid       = "DescribeFleetGroups"
    effect    = "Allow"
    actions   = ["autoscaling:DescribeAutoScalingGroups", "autoscaling:DescribeAutoScalingInstances", "autoscaling:DescribeScalingActivities"]
    resources = ["*"]
  }

  # Scale and terminate only the worker fleets this controller owns.
  statement {
    sid    = "ControlFleetGroups"
    effect = "Allow"
    actions = [
      "autoscaling:SetDesiredCapacity",
      "autoscaling:UpdateAutoScalingGroup",
      "autoscaling:DetachInstances",
      "autoscaling:SetInstanceProtection",
    ]
    resources = [
      for name in var.worker_fleet_names :
      "arn:${data.aws_partition.this.partition}:autoscaling:${data.aws_region.this.region}:${data.aws_caller_identity.this.account_id}:autoScalingGroup:*:autoScalingGroupName/${name}"
    ]
  }

  statement {
    sid       = "MarkWorkerRemoval"
    effect    = "Allow"
    actions   = ["ec2:CreateTags"]
    resources = [local.worker_instance_arn]

    condition {
      test     = "StringEquals"
      variable = "ec2:ResourceTag/${var.worker_fleet_tag.key}"
      values   = var.worker_fleet_tag.values
    }

    condition {
      test     = "ForAllValues:StringEquals"
      variable = "aws:TagKeys"
      values   = ["gang-retirement"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:RequestTag/gang-retirement"
      values   = ["authorized"]
    }
  }

  statement {
    sid       = "TerminateMarkedWorkers"
    effect    = "Allow"
    actions   = ["ec2:TerminateInstances"]
    resources = [local.worker_instance_arn]

    condition {
      test     = "StringEquals"
      variable = "ec2:ResourceTag/${var.worker_fleet_tag.key}"
      values   = var.worker_fleet_tag.values
    }

    condition {
      test     = "StringEquals"
      variable = "ec2:ResourceTag/gang-retirement"
      values   = ["authorized"]
    }
  }

  dynamic "statement" {
    for_each = var.dynamodb_table_arn == null ? [] : [var.dynamodb_table_arn]
    content {
      sid    = "Database"
      effect = "Allow"
      actions = [
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:Query",
        "dynamodb:ConditionCheckItem",
      ]
      resources = [statement.value]
    }
  }

  # Describing instances does not support resource-level scoping.
  statement {
    sid       = "DescribeInstances"
    effect    = "Allow"
    actions   = ["ec2:DescribeInstances"]
    resources = ["*"]
  }

  dynamic "statement" {
    for_each = var.events_queue_arn == null ? [] : [var.events_queue_arn]
    content {
      sid       = "ObserveAwsEvents"
      effect    = "Allow"
      actions   = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"]
      resources = [statement.value]
    }
  }

  # Decrypt the customer managed key of the secret parameters, and only for calls made through SSM. Present only when secret_parameters_kms_key_arn is set; the AWS-managed key needs no grant.
  dynamic "statement" {
    for_each = length(var.secret_parameters) > 0 && var.secret_parameters_kms_key_arn != null ? [1] : []
    content {
      sid       = "DecryptSecrets"
      effect    = "Allow"
      actions   = ["kms:Decrypt"]
      resources = [var.secret_parameters_kms_key_arn]

      condition {
        test     = "StringEquals"
        variable = "kms:ViaService"
        values   = ["ssm.${data.aws_region.this.region}.amazonaws.com"]
      }
    }
  }
}

# The instance-role module owns the role, the instance profile, the SSM agent permissions and every parameter read: the configuration parameter and the secret parameters.
module "instance_role" {
  source = "../instance-role"

  name                         = var.name
  iam_name_prefix              = var.iam_name_prefix
  iam_permissions_boundary_arn = var.iam_permissions_boundary_arn
  tags                         = var.tags
  readable_parameter_arns      = concat(var.config_parameter_arns, local.secret_parameter_arns)
  assume_role_services         = local.service_shape ? ["ec2.amazonaws.com", "ecs-tasks.amazonaws.com"] : ["ec2.amazonaws.com"]
  policy_json                  = data.aws_iam_policy_document.this.json
}

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.0" }
  }
}

provider "aws" {
  region = var.region
}

variable "region" { default = "us-east-1" }
variable "environment" { default = "dev" }
variable "alert_email" {
  description = "Email subscribed to critical alerts"
  type        = string
}
variable "report_retention_days" { default = 365 }

locals {
  prefix = "sentinel-${var.environment}"
}

resource "aws_s3_bucket" "reports" {
  bucket = "${local.prefix}-reports"
}

resource "aws_s3_bucket_versioning" "reports" {
  bucket = aws_s3_bucket.reports.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "reports" {
  bucket = aws_s3_bucket.reports.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}

resource "aws_s3_bucket_public_access_block" "reports" {
  bucket                  = aws_s3_bucket.reports.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "reports" {
  bucket = aws_s3_bucket.reports.id
  rule {
    id     = "expire-old-reports"
    status = "Enabled"
    filter {}
    transition {
      days          = 90
      storage_class = "STANDARD_IA"
    }
    expiration { days = var.report_retention_days }
  }
}

resource "aws_sns_topic" "alerts" {
  name = "${local.prefix}-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# Least-privilege policy for whatever runs Sentinel (ECS task role, Airflow worker, ...)
data "aws_iam_policy_document" "sentinel" {
  statement {
    actions   = ["s3:PutObject", "s3:GetObject", "s3:ListBucket"]
    resources = [aws_s3_bucket.reports.arn, "${aws_s3_bucket.reports.arn}/*"]
  }
  statement {
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
  }
  statement {
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = ["Sentinel"]
    }
  }
}

resource "aws_iam_policy" "sentinel" {
  name   = "${local.prefix}-runtime"
  policy = data.aws_iam_policy_document.sentinel.json
}

# Page when a dataset's quality score drops (published by CloudWatchPublisher)
resource "aws_cloudwatch_metric_alarm" "quality_score_low" {
  alarm_name          = "${local.prefix}-quality-score-low"
  namespace           = "Sentinel"
  metric_name         = "QualityScore"
  statistic           = "Minimum"
  period              = 900
  evaluation_periods  = 1
  threshold           = 80
  comparison_operator = "LessThanThreshold"
  treat_missing_data  = "breaching" # no data == no monitoring == alarm
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

output "reports_bucket" { value = aws_s3_bucket.reports.bucket }
output "alerts_topic_arn" { value = aws_sns_topic.alerts.arn }
output "runtime_policy_arn" { value = aws_iam_policy.sentinel.arn }

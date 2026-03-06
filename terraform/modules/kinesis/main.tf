variable "environment" {
  type = string
}

variable "project" {
  type = string
}

variable "s3_silver_bucket_arn" {
  type = string
}

resource "aws_kinesis_stream" "ride_events" {
  name             = "${var.project}-${var.environment}-ride-events"
  shard_count      = 2
  retention_period = 48

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }

  tags = {
    Name = "${var.project}-ride-events"
  }
}

resource "aws_iam_role" "firehose" {
  name = "${var.project}-${var.environment}-firehose-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "firehose.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "firehose_s3" {
  name = "${var.project}-firehose-s3-policy"
  role = aws_iam_role.firehose.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:AbortMultipartUpload",
          "s3:GetBucketLocation",
          "s3:GetObject",
          "s3:ListBucket",
          "s3:ListBucketMultipartUploads",
          "s3:PutObject"
        ]
        Resource = [
          var.s3_silver_bucket_arn,
          "${var.s3_silver_bucket_arn}/*"
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "kinesis:DescribeStream",
          "kinesis:GetShardIterator",
          "kinesis:GetRecords",
          "kinesis:ListShards"
        ]
        Resource = aws_kinesis_stream.ride_events.arn
      }
    ]
  })
}

resource "aws_kinesis_firehose_delivery_stream" "ride_events_to_s3" {
  name        = "${var.project}-${var.environment}-firehose"
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.ride_events.arn
    role_arn           = aws_iam_role.firehose.arn
  }

  extended_s3_configuration {
    role_arn   = aws_iam_role.firehose.arn
    bucket_arn = var.s3_silver_bucket_arn

    prefix              = "streaming/rides/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/hour=!{timestamp:HH}/"
    error_output_prefix = "streaming/errors/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/!{firehose:error-output-type}/"

    buffering_size     = 64
    buffering_interval = 300
    compression_format = "GZIP"

    processing_configuration {
      enabled = false
    }

    cloudwatch_logging_options {
      enabled         = true
      log_group_name  = "/aws/kinesisfirehose/${var.project}-${var.environment}"
      log_stream_name = "DestinationDelivery"
    }
  }
}

output "stream_arn" {
  value = aws_kinesis_stream.ride_events.arn
}

output "stream_name" {
  value = aws_kinesis_stream.ride_events.name
}

output "firehose_arn" {
  value = aws_kinesis_firehose_delivery_stream.ride_events_to_s3.arn
}

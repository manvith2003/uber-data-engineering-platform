variable "environment" {
  type = string
}

variable "project" {
  type = string
}

variable "bronze_bucket" {
  type = string
}

variable "silver_bucket" {
  type = string
}

variable "gold_bucket" {
  type = string
}

variable "bronze_bucket_arn" {
  type = string
}

variable "silver_bucket_arn" {
  type = string
}

variable "gold_bucket_arn" {
  type = string
}

resource "aws_iam_role" "glue" {
  name = "${var.project}-${var.environment}-glue-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "glue.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_s3" {
  name = "${var.project}-glue-s3-policy"
  role = aws_iam_role.glue.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket"
        ]
        Resource = [
          var.bronze_bucket_arn, "${var.bronze_bucket_arn}/*",
          var.silver_bucket_arn, "${var.silver_bucket_arn}/*",
          var.gold_bucket_arn, "${var.gold_bucket_arn}/*"
        ]
      }
    ]
  })
}

resource "aws_glue_catalog_database" "uber" {
  name = "${var.project}_${var.environment}_db"

  description = "Uber ride analytics data catalog"
}

resource "aws_glue_crawler" "bronze" {
  database_name = aws_glue_catalog_database.uber.name
  name          = "${var.project}-${var.environment}-bronze-crawler"
  role          = aws_iam_role.glue.arn

  s3_target {
    path = "s3://${var.bronze_bucket}/rides/"
  }

  schedule = "cron(0 */6 * * ? *)"

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "LOG"
  }

  configuration = jsonencode({
    Version = 1.0
    Grouping = {
      TableGroupingPolicy = "CombineCompatibleSchemas"
    }
  })
}

resource "aws_glue_crawler" "silver" {
  database_name = aws_glue_catalog_database.uber.name
  name          = "${var.project}-${var.environment}-silver-crawler"
  role          = aws_iam_role.glue.arn

  s3_target {
    path = "s3://${var.silver_bucket}/rides/"
  }

  schedule = "cron(0 */6 * * ? *)"
}

resource "aws_glue_crawler" "gold" {
  database_name = aws_glue_catalog_database.uber.name
  name          = "${var.project}-${var.environment}-gold-crawler"
  role          = aws_iam_role.glue.arn

  s3_target {
    path = "s3://${var.gold_bucket}/"
  }

  schedule = "cron(0 1 * * ? *)"
}

resource "aws_glue_job" "bronze_to_silver" {
  name     = "${var.project}-${var.environment}-bronze-to-silver"
  role_arn = aws_iam_role.glue.arn

  command {
    script_location = "s3://${var.project}-${var.environment}-scripts/glue/bronze_to_silver.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"          = "python"
    "--job-bookmark-option"   = "job-bookmark-enable"
    "--enable-metrics"        = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--BRONZE_BUCKET"         = var.bronze_bucket
    "--SILVER_BUCKET"         = var.silver_bucket
    "--DATABASE_NAME"         = aws_glue_catalog_database.uber.name
  }

  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 5
  timeout           = 120
  max_retries       = 1
}

resource "aws_glue_job" "silver_to_gold" {
  name     = "${var.project}-${var.environment}-silver-to-gold"
  role_arn = aws_iam_role.glue.arn

  command {
    script_location = "s3://${var.project}-${var.environment}-scripts/glue/silver_to_gold.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"          = "python"
    "--job-bookmark-option"   = "job-bookmark-enable"
    "--enable-metrics"        = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--SILVER_BUCKET"         = var.silver_bucket
    "--GOLD_BUCKET"           = var.gold_bucket
    "--DATABASE_NAME"         = aws_glue_catalog_database.uber.name
  }

  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 5
  timeout           = 120
  max_retries       = 1
}

output "database_name" {
  value = aws_glue_catalog_database.uber.name
}

output "bronze_to_silver_job_name" {
  value = aws_glue_job.bronze_to_silver.name
}

output "silver_to_gold_job_name" {
  value = aws_glue_job.silver_to_gold.name
}

output "crawler_name" {
  value = aws_glue_crawler.bronze.name
}

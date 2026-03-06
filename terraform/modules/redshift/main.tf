variable "environment" {
  type = string
}

variable "project" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "subnet_ids" {
  type = list(string)
}

variable "gold_bucket_arn" {
  type = string
}

resource "aws_iam_role" "redshift" {
  name = "${var.project}-${var.environment}-redshift-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "redshift.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "redshift_s3" {
  name = "${var.project}-redshift-s3-policy"
  role = aws_iam_role.redshift.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:ListBucket",
          "s3:GetBucketLocation"
        ]
        Resource = [
          var.gold_bucket_arn,
          "${var.gold_bucket_arn}/*"
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "glue:GetTable",
          "glue:GetTables",
          "glue:GetDatabase",
          "glue:GetDatabases",
          "glue:GetPartition",
          "glue:GetPartitions"
        ]
        Resource = "*"
      }
    ]
  })
}

resource "aws_redshift_subnet_group" "main" {
  name       = "${var.project}-${var.environment}-subnet-group"
  subnet_ids = var.subnet_ids

  tags = {
    Name = "${var.project}-${var.environment}-redshift-subnet"
  }
}

resource "aws_redshift_parameter_group" "main" {
  name   = "${var.project}-${var.environment}-params"
  family = "redshift-1.0"

  parameter {
    name  = "require_ssl"
    value = "true"
  }

  parameter {
    name  = "enable_user_activity_logging"
    value = "true"
  }

  parameter {
    name  = "max_concurrency_scaling_clusters"
    value = "1"
  }
}

resource "aws_redshift_cluster" "main" {
  cluster_identifier        = "${var.project}-${var.environment}-cluster"
  database_name             = "uber_analytics"
  master_username           = "admin"
  master_password           = "ChangeMe123!"
  node_type                 = "dc2.large"
  cluster_type              = "multi-node"
  number_of_nodes           = 2
  iam_roles                 = [aws_iam_role.redshift.arn]
  cluster_subnet_group_name = aws_redshift_subnet_group.main.name
  cluster_parameter_group_name = aws_redshift_parameter_group.main.name

  skip_final_snapshot = true
  encrypted          = true

  enhanced_vpc_routing = true
  publicly_accessible  = false

  logging {
    enable = true
  }

  tags = {
    Name = "${var.project}-${var.environment}-redshift"
  }
}

output "cluster_endpoint" {
  value = aws_redshift_cluster.main.endpoint
}

output "cluster_id" {
  value = aws_redshift_cluster.main.id
}

output "redshift_role_arn" {
  value = aws_iam_role.redshift.arn
}

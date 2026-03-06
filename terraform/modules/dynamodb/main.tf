variable "environment" {
  type = string
}

variable "project" {
  type = string
}

resource "aws_dynamodb_table" "ride_metrics" {
  name         = "${var.project}-${var.environment}-ride-metrics"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "city"
  range_key    = "timestamp"

  attribute {
    name = "city"
    type = "S"
  }

  attribute {
    name = "timestamp"
    type = "S"
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  point_in_time_recovery {
    enabled = true
  }

  tags = {
    Name = "${var.project}-ride-metrics"
  }
}

output "table_name" {
  value = aws_dynamodb_table.ride_metrics.name
}

output "table_arn" {
  value = aws_dynamodb_table.ride_metrics.arn
}

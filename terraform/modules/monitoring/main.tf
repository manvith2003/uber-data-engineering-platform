variable "environment" {
  type = string
}

variable "project" {
  type = string
}

variable "kinesis_stream_name" {
  type = string
}

variable "alert_email" {
  type = string
}

resource "aws_sns_topic" "pipeline_alerts" {
  name = "${var.project}-${var.environment}-pipeline-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.pipeline_alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

resource "aws_cloudwatch_metric_alarm" "kinesis_iterator_age" {
  alarm_name          = "${var.project}-${var.environment}-kinesis-lag"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "GetRecords.IteratorAgeMilliseconds"
  namespace           = "AWS/Kinesis"
  period              = 300
  statistic           = "Maximum"
  threshold           = 300000
  alarm_description   = "Kinesis consumer lag exceeds 5 minutes"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]

  dimensions = {
    StreamName = var.kinesis_stream_name
  }
}

resource "aws_cloudwatch_metric_alarm" "lambda_errors" {
  alarm_name          = "${var.project}-${var.environment}-lambda-errors"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "Errors"
  namespace           = "AWS/Lambda"
  period              = 300
  statistic           = "Sum"
  threshold           = 10
  alarm_description   = "Lambda error rate too high"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]

  dimensions = {
    FunctionName = "${var.project}-${var.environment}-stream-processor"
  }
}

resource "aws_cloudwatch_metric_alarm" "glue_job_failure" {
  alarm_name          = "${var.project}-${var.environment}-glue-failure"
  comparison_operator = "GreaterThanOrEqualToThreshold"
  evaluation_periods  = 1
  metric_name         = "glue.driver.aggregate.numFailedTasks"
  namespace           = "Glue"
  period              = 300
  statistic           = "Sum"
  threshold           = 1
  alarm_description   = "Glue ETL job task failure detected"
  alarm_actions       = [aws_sns_topic.pipeline_alerts.arn]
}

resource "aws_cloudwatch_dashboard" "main" {
  dashboard_name = "${var.project}-${var.environment}-dashboard"

  dashboard_body = jsonencode({
    widgets = [
      {
        type   = "metric"
        x      = 0
        y      = 0
        width  = 12
        height = 6
        properties = {
          title   = "Kinesis - Incoming Records"
          metrics = [
            ["AWS/Kinesis", "IncomingRecords", "StreamName", var.kinesis_stream_name, { stat = "Sum", period = 300 }]
          ]
          view    = "timeSeries"
          region  = "us-east-1"
          period  = 300
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 0
        width  = 12
        height = 6
        properties = {
          title   = "Kinesis - Iterator Age"
          metrics = [
            ["AWS/Kinesis", "GetRecords.IteratorAgeMilliseconds", "StreamName", var.kinesis_stream_name, { stat = "Maximum", period = 300 }]
          ]
          view    = "timeSeries"
          region  = "us-east-1"
        }
      },
      {
        type   = "metric"
        x      = 0
        y      = 6
        width  = 12
        height = 6
        properties = {
          title   = "Lambda - Invocations & Errors"
          metrics = [
            ["AWS/Lambda", "Invocations", "FunctionName", "${var.project}-${var.environment}-stream-processor", { stat = "Sum" }],
            ["AWS/Lambda", "Errors", "FunctionName", "${var.project}-${var.environment}-stream-processor", { stat = "Sum" }]
          ]
          view    = "timeSeries"
          region  = "us-east-1"
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 6
        width  = 12
        height = 6
        properties = {
          title   = "Lambda - Duration"
          metrics = [
            ["AWS/Lambda", "Duration", "FunctionName", "${var.project}-${var.environment}-stream-processor", { stat = "Average" }],
            ["AWS/Lambda", "Duration", "FunctionName", "${var.project}-${var.environment}-kinesis-producer", { stat = "Average" }]
          ]
          view    = "timeSeries"
          region  = "us-east-1"
        }
      }
    ]
  })
}

output "sns_topic_arn" {
  value = aws_sns_topic.pipeline_alerts.arn
}

output "dashboard_name" {
  value = aws_cloudwatch_dashboard.main.dashboard_name
}

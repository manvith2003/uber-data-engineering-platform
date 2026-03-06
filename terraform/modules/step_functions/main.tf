variable "environment" {
  type = string
}

variable "project" {
  type = string
}

variable "glue_bronze_to_silver_name" {
  type = string
}

variable "glue_silver_to_gold_name" {
  type = string
}

variable "glue_crawler_name" {
  type = string
}

resource "aws_iam_role" "step_functions" {
  name = "${var.project}-${var.environment}-sfn-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "states.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "step_functions" {
  name = "${var.project}-sfn-policy"
  role = aws_iam_role.step_functions.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "glue:StartJobRun",
          "glue:GetJobRun",
          "glue:GetJobRuns",
          "glue:BatchStopJobRun",
          "glue:StartCrawler",
          "glue:GetCrawler"
        ]
        Resource = "*"
      },
      {
        Effect = "Allow"
        Action = [
          "sns:Publish"
        ]
        Resource = "*"
      }
    ]
  })
}

resource "aws_sfn_state_machine" "etl_pipeline" {
  name     = "${var.project}-${var.environment}-etl-pipeline"
  role_arn = aws_iam_role.step_functions.arn

  definition = jsonencode({
    Comment = "Uber Data Engineering ETL Pipeline"
    StartAt = "RunBronzeCrawler"
    States = {
      RunBronzeCrawler = {
        Type     = "Task"
        Resource = "arn:aws:states:::glue:startCrawler"
        Parameters = {
          Name = var.glue_crawler_name
        }
        Next = "WaitForCrawler"
      }
      WaitForCrawler = {
        Type    = "Wait"
        Seconds = 60
        Next    = "BronzeToSilverETL"
      }
      BronzeToSilverETL = {
        Type     = "Task"
        Resource = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = {
          JobName = var.glue_bronze_to_silver_name
        }
        Catch = [
          {
            ErrorEquals = ["States.ALL"]
            Next        = "ETLFailed"
          }
        ]
        Next = "SilverToGoldETL"
      }
      SilverToGoldETL = {
        Type     = "Task"
        Resource = "arn:aws:states:::glue:startJobRun.sync"
        Parameters = {
          JobName = var.glue_silver_to_gold_name
        }
        Catch = [
          {
            ErrorEquals = ["States.ALL"]
            Next        = "ETLFailed"
          }
        ]
        Next = "ETLSucceeded"
      }
      ETLSucceeded = {
        Type = "Succeed"
      }
      ETLFailed = {
        Type  = "Task"
        Resource = "arn:aws:states:::sns:publish"
        Parameters = {
          "TopicArn.$" = "$.alert_topic_arn"
          Message      = "ETL Pipeline Failed"
          Subject      = "Uber DE Pipeline Failure Alert"
        }
        Next = "FailState"
      }
      FailState = {
        Type  = "Fail"
        Error = "ETLPipelineFailed"
        Cause = "One or more ETL jobs failed"
      }
    }
  })

  tags = {
    Name = "${var.project}-etl-pipeline"
  }
}

output "state_machine_arn" {
  value = aws_sfn_state_machine.etl_pipeline.arn
}

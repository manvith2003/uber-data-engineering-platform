variable "environment" {
  type = string
}

variable "project" {
  type = string
}

variable "kinesis_stream_arn" {
  type = string
}

variable "kinesis_stream_name" {
  type = string
}

variable "bronze_bucket" {
  type = string
}

variable "silver_bucket" {
  type = string
}

variable "dynamodb_table_name" {
  type = string
}

variable "vpc_subnet_ids" {
  type = list(string)
}

variable "vpc_security_group_ids" {
  type = list(string)
}

resource "aws_iam_role" "lambda" {
  name = "${var.project}-${var.environment}-lambda-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "lambda.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_vpc" {
  role       = aws_iam_role.lambda.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaVPCAccessExecutionRole"
}

resource "aws_iam_role_policy" "lambda_permissions" {
  name = "${var.project}-lambda-policy"
  role = aws_iam_role.lambda.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "kinesis:PutRecord",
          "kinesis:PutRecords",
          "kinesis:GetRecords",
          "kinesis:GetShardIterator",
          "kinesis:DescribeStream",
          "kinesis:ListShards"
        ]
        Resource = var.kinesis_stream_arn
      },
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:ListBucket"
        ]
        Resource = [
          "arn:aws:s3:::${var.bronze_bucket}",
          "arn:aws:s3:::${var.bronze_bucket}/*",
          "arn:aws:s3:::${var.silver_bucket}",
          "arn:aws:s3:::${var.silver_bucket}/*"
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "dynamodb:PutItem",
          "dynamodb:UpdateItem",
          "dynamodb:GetItem"
        ]
        Resource = "arn:aws:dynamodb:*:*:table/${var.dynamodb_table_name}"
      },
      {
        Effect = "Allow"
        Action = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "arn:aws:logs:*:*:*"
      }
    ]
  })
}

resource "aws_lambda_function" "kinesis_producer" {
  filename         = "${path.module}/placeholder.zip"
  function_name    = "${var.project}-${var.environment}-kinesis-producer"
  role             = aws_iam_role.lambda.arn
  handler          = "handler.handler"
  runtime          = "python3.12"
  timeout          = 30
  memory_size      = 256

  environment {
    variables = {
      KINESIS_STREAM_NAME = var.kinesis_stream_name
      ENVIRONMENT         = var.environment
    }
  }

  tags = {
    Name     = "${var.project}-kinesis-producer"
    Function = "ingestion"
  }
}

resource "aws_lambda_function" "s3_trigger" {
  filename         = "${path.module}/placeholder.zip"
  function_name    = "${var.project}-${var.environment}-s3-trigger"
  role             = aws_iam_role.lambda.arn
  handler          = "handler.handler"
  runtime          = "python3.12"
  timeout          = 120
  memory_size      = 512

  environment {
    variables = {
      BRONZE_BUCKET = var.bronze_bucket
      ENVIRONMENT   = var.environment
    }
  }

  tags = {
    Name     = "${var.project}-s3-trigger"
    Function = "ingestion"
  }
}

resource "aws_lambda_function" "stream_processor" {
  filename         = "${path.module}/placeholder.zip"
  function_name    = "${var.project}-${var.environment}-stream-processor"
  role             = aws_iam_role.lambda.arn
  handler          = "handler.handler"
  runtime          = "python3.12"
  timeout          = 60
  memory_size      = 512

  environment {
    variables = {
      DYNAMODB_TABLE = var.dynamodb_table_name
      ENVIRONMENT    = var.environment
    }
  }

  tags = {
    Name     = "${var.project}-stream-processor"
    Function = "streaming"
  }
}

resource "aws_lambda_event_source_mapping" "kinesis" {
  event_source_arn                   = var.kinesis_stream_arn
  function_name                      = aws_lambda_function.stream_processor.arn
  starting_position                  = "LATEST"
  batch_size                         = 100
  maximum_batching_window_in_seconds = 5
  parallelization_factor             = 2

  bisect_batch_on_function_error = true
  maximum_retry_attempts         = 3
}

resource "aws_s3_bucket_notification" "bronze_trigger" {
  bucket = var.bronze_bucket

  lambda_function {
    lambda_function_arn = aws_lambda_function.s3_trigger.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "raw/"
    filter_suffix       = ".json"
  }
}

resource "aws_lambda_permission" "s3_invoke" {
  statement_id  = "AllowS3Invoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.s3_trigger.function_name
  principal     = "s3.amazonaws.com"
  source_arn    = "arn:aws:s3:::${var.bronze_bucket}"
}

resource "aws_api_gateway_rest_api" "rides" {
  name        = "${var.project}-${var.environment}-api"
  description = "Uber Ride Events Ingestion API"
}

resource "aws_api_gateway_resource" "rides" {
  rest_api_id = aws_api_gateway_rest_api.rides.id
  parent_id   = aws_api_gateway_rest_api.rides.root_resource_id
  path_part   = "rides"
}

resource "aws_api_gateway_method" "post_rides" {
  rest_api_id   = aws_api_gateway_rest_api.rides.id
  resource_id   = aws_api_gateway_resource.rides.id
  http_method   = "POST"
  authorization = "NONE"
}

resource "aws_api_gateway_integration" "lambda" {
  rest_api_id             = aws_api_gateway_rest_api.rides.id
  resource_id             = aws_api_gateway_resource.rides.id
  http_method             = aws_api_gateway_method.post_rides.http_method
  integration_http_method = "POST"
  type                    = "AWS_PROXY"
  uri                     = aws_lambda_function.kinesis_producer.invoke_arn
}

resource "aws_api_gateway_deployment" "rides" {
  rest_api_id = aws_api_gateway_rest_api.rides.id
  stage_name  = var.environment

  depends_on = [aws_api_gateway_integration.lambda]
}

resource "aws_lambda_permission" "api_gateway" {
  statement_id  = "AllowAPIGatewayInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.kinesis_producer.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_api_gateway_rest_api.rides.execution_arn}/*/*/*"
}

output "api_gateway_url" {
  value = "${aws_api_gateway_deployment.rides.invoke_url}/rides"
}

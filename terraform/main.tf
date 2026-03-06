terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  backend "s3" {
    bucket         = "uber-de-terraform-state"
    key            = "infrastructure/terraform.tfstate"
    region         = "us-east-1"
    dynamodb_table = "terraform-state-lock"
    encrypt        = true
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "uber-data-engineering"
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  }
}

module "vpc" {
  source      = "./modules/vpc"
  environment = var.environment
  project     = var.project_name
}

module "s3" {
  source      = "./modules/s3"
  environment = var.environment
  project     = var.project_name
}

module "kinesis" {
  source      = "./modules/kinesis"
  environment = var.environment
  project     = var.project_name
  s3_silver_bucket_arn = module.s3.silver_bucket_arn
}

module "dynamodb" {
  source      = "./modules/dynamodb"
  environment = var.environment
  project     = var.project_name
}

module "lambda" {
  source               = "./modules/lambda"
  environment          = var.environment
  project              = var.project_name
  kinesis_stream_arn   = module.kinesis.stream_arn
  kinesis_stream_name  = module.kinesis.stream_name
  bronze_bucket        = module.s3.bronze_bucket_id
  silver_bucket        = module.s3.silver_bucket_id
  dynamodb_table_name  = module.dynamodb.table_name
  vpc_subnet_ids       = module.vpc.private_subnet_ids
  vpc_security_group_ids = [module.vpc.lambda_security_group_id]
}

module "glue" {
  source             = "./modules/glue"
  environment        = var.environment
  project            = var.project_name
  bronze_bucket      = module.s3.bronze_bucket_id
  silver_bucket      = module.s3.silver_bucket_id
  gold_bucket        = module.s3.gold_bucket_id
  bronze_bucket_arn  = module.s3.bronze_bucket_arn
  silver_bucket_arn  = module.s3.silver_bucket_arn
  gold_bucket_arn    = module.s3.gold_bucket_arn
}

module "redshift" {
  source             = "./modules/redshift"
  environment        = var.environment
  project            = var.project_name
  vpc_id             = module.vpc.vpc_id
  subnet_ids         = module.vpc.private_subnet_ids
  gold_bucket_arn    = module.s3.gold_bucket_arn
}

module "emr" {
  source             = "./modules/emr"
  environment        = var.environment
  project            = var.project_name
  vpc_id             = module.vpc.vpc_id
  subnet_id          = module.vpc.private_subnet_ids[0]
  bronze_bucket_arn  = module.s3.bronze_bucket_arn
  silver_bucket_arn  = module.s3.silver_bucket_arn
  gold_bucket_arn    = module.s3.gold_bucket_arn
}

module "step_functions" {
  source              = "./modules/step_functions"
  environment         = var.environment
  project             = var.project_name
  glue_bronze_to_silver_name = module.glue.bronze_to_silver_job_name
  glue_silver_to_gold_name   = module.glue.silver_to_gold_job_name
  glue_crawler_name   = module.glue.crawler_name
}

module "monitoring" {
  source              = "./modules/monitoring"
  environment         = var.environment
  project             = var.project_name
  kinesis_stream_name = module.kinesis.stream_name
  alert_email         = var.alert_email
}

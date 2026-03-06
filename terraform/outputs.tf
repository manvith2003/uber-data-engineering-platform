output "vpc_id" {
  value = module.vpc.vpc_id
}

output "s3_bronze_bucket" {
  value = module.s3.bronze_bucket_id
}

output "s3_silver_bucket" {
  value = module.s3.silver_bucket_id
}

output "s3_gold_bucket" {
  value = module.s3.gold_bucket_id
}

output "kinesis_stream_name" {
  value = module.kinesis.stream_name
}

output "redshift_endpoint" {
  value = module.redshift.cluster_endpoint
}

output "glue_database_name" {
  value = module.glue.database_name
}

output "api_gateway_url" {
  value = module.lambda.api_gateway_url
}

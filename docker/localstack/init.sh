#!/bin/bash
set -e

echo "=========================================="
echo "  Initializing LocalStack AWS Resources"
echo "=========================================="

ENDPOINT="http://localhost:4566"

# ---- S3 Buckets (Data Lake) ----
echo "Creating S3 buckets..."
awslocal s3 mb s3://uber-de-dev-bronze
awslocal s3 mb s3://uber-de-dev-silver
awslocal s3 mb s3://uber-de-dev-gold
awslocal s3 mb s3://uber-de-dev-scripts

# Create folder structure
for bucket in bronze silver gold; do
    awslocal s3api put-object --bucket uber-de-dev-$bucket --key rides/
done

echo "S3 buckets created ✓"

# ---- Kinesis Streams ----
echo "Creating Kinesis streams..."
awslocal kinesis create-stream \
    --stream-name uber-de-dev-ride-events \
    --shard-count 2

echo "Kinesis streams created ✓"

# ---- DynamoDB Tables ----
echo "Creating DynamoDB tables..."
awslocal dynamodb create-table \
    --table-name uber-de-dev-ride-metrics \
    --attribute-definitions \
        AttributeName=city,AttributeType=S \
        AttributeName=timestamp,AttributeType=S \
    --key-schema \
        AttributeName=city,KeyType=HASH \
        AttributeName=timestamp,KeyType=RANGE \
    --billing-mode PAY_PER_REQUEST

echo "DynamoDB tables created ✓"

# ---- SNS Topics ----
echo "Creating SNS topics..."
awslocal sns create-topic --name uber-de-dev-pipeline-alerts

echo "SNS topics created ✓"

# ---- SQS Queues ----
echo "Creating SQS queues..."
awslocal sqs create-queue --queue-name uber-de-dev-dead-letter
awslocal sqs create-queue --queue-name uber-de-dev-events

echo "SQS queues created ✓"

echo "=========================================="
echo "  LocalStack Initialization Complete!"
echo "=========================================="
echo ""
echo "Resources created:"
echo "  S3: uber-de-dev-{bronze,silver,gold,scripts}"
echo "  Kinesis: uber-de-dev-ride-events (2 shards)"
echo "  DynamoDB: uber-de-dev-ride-metrics"
echo "  SNS: uber-de-dev-pipeline-alerts"
echo "  SQS: uber-de-dev-{dead-letter,events}"

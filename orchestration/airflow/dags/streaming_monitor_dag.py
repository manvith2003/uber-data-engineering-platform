from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.amazon.aws.sensors.kinesis import KinesisAnalyticsSensor
from airflow.providers.amazon.aws.operators.sns import SnsPublishOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
import boto3

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email": ["team@example.com"],
    "email_on_failure": True,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "start_date": datetime(2024, 1, 1),
}

dag = DAG(
    dag_id="streaming_health_monitor",
    default_args=default_args,
    description="Monitor Kinesis, Lambda, and DynamoDB health for streaming pipeline",
    schedule_interval="*/15 * * * *",  # Every 15 minutes
    catchup=False,
    max_active_runs=1,
    tags=["uber", "streaming", "monitoring"],
)


def check_kinesis_health(**context):
    client = boto3.client("kinesis", region_name="us-east-1")
    stream_name = "uber-de-dev-ride-events"

    response = client.describe_stream_summary(StreamName=stream_name)
    summary = response["StreamDescriptionSummary"]

    status = summary["StreamStatus"]
    shard_count = summary["OpenShardCount"]

    print(f"Stream: {stream_name}")
    print(f"Status: {status}")
    print(f"Open Shards: {shard_count}")

    if status != "ACTIVE":
        raise Exception(f"Kinesis stream is not active: {status}")

    cw = boto3.client("cloudwatch", region_name="us-east-1")
    metrics = cw.get_metric_statistics(
        Namespace="AWS/Kinesis",
        MetricName="GetRecords.IteratorAgeMilliseconds",
        Dimensions=[{"Name": "StreamName", "Value": stream_name}],
        StartTime=datetime.utcnow() - timedelta(minutes=15),
        EndTime=datetime.utcnow(),
        Period=300,
        Statistics=["Maximum"],
    )

    if metrics["Datapoints"]:
        max_lag = max(dp["Maximum"] for dp in metrics["Datapoints"])
        print(f"Max consumer lag: {max_lag / 1000:.1f} seconds")
        if max_lag > 300000:
            raise Exception(f"Consumer lag too high: {max_lag / 1000:.1f}s")

    return {"status": status, "shards": shard_count}


def check_lambda_health(**context):
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    function_name = "uber-de-dev-stream-processor"

    error_metrics = cw.get_metric_statistics(
        Namespace="AWS/Lambda",
        MetricName="Errors",
        Dimensions=[{"Name": "FunctionName", "Value": function_name}],
        StartTime=datetime.utcnow() - timedelta(minutes=15),
        EndTime=datetime.utcnow(),
        Period=900,
        Statistics=["Sum"],
    )

    invocation_metrics = cw.get_metric_statistics(
        Namespace="AWS/Lambda",
        MetricName="Invocations",
        Dimensions=[{"Name": "FunctionName", "Value": function_name}],
        StartTime=datetime.utcnow() - timedelta(minutes=15),
        EndTime=datetime.utcnow(),
        Period=900,
        Statistics=["Sum"],
    )

    errors = sum(dp["Sum"] for dp in error_metrics.get("Datapoints", []))
    invocations = sum(dp["Sum"] for dp in invocation_metrics.get("Datapoints", []))

    error_rate = (errors / invocations * 100) if invocations > 0 else 0

    print(f"Lambda: {function_name}")
    print(f"Invocations (15m): {invocations}")
    print(f"Errors (15m): {errors}")
    print(f"Error rate: {error_rate:.2f}%")

    if error_rate > 5:
        raise Exception(f"Lambda error rate too high: {error_rate:.2f}%")

    return {"invocations": invocations, "errors": errors, "error_rate": error_rate}


def check_dynamodb_health(**context):
    dynamodb = boto3.client("dynamodb", region_name="us-east-1")
    table_name = "uber-de-dev-ride-metrics"

    response = dynamodb.describe_table(TableName=table_name)
    table = response["Table"]

    status = table["TableStatus"]
    item_count = table["ItemCount"]

    print(f"DynamoDB table: {table_name}")
    print(f"Status: {status}")
    print(f"Item count: {item_count}")

    if status != "ACTIVE":
        raise Exception(f"DynamoDB table is not active: {status}")

    return {"status": status, "items": item_count}


with dag:
    kinesis_check = PythonOperator(
        task_id="check_kinesis",
        python_callable=check_kinesis_health,
    )

    lambda_check = PythonOperator(
        task_id="check_lambda",
        python_callable=check_lambda_health,
    )

    dynamodb_check = PythonOperator(
        task_id="check_dynamodb",
        python_callable=check_dynamodb_health,
    )

    notify_issue = SnsPublishOperator(
        task_id="notify_streaming_issue",
        target_arn="arn:aws:sns:us-east-1:ACCOUNT_ID:uber-de-dev-pipeline-alerts",
        message="Streaming pipeline health check FAILED at {{ ts }}",
        subject="[ALERT] Streaming Pipeline Issue",
        aws_conn_id="aws_default",
        trigger_rule="one_failed",
    )

    [kinesis_check, lambda_check, dynamodb_check] >> notify_issue

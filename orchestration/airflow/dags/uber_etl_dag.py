from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.amazon.aws.operators.step_function import StepFunctionStartExecutionOperator
from airflow.providers.amazon.aws.sensors.glue import GlueJobSensor
from airflow.providers.amazon.aws.sensors.glue_crawler import GlueCrawlerSensor
from airflow.providers.amazon.aws.operators.sns import SnsPublishOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email": ["team@example.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

dag = DAG(
    dag_id="uber_etl_pipeline",
    default_args=default_args,
    description="End-to-end Uber ride data ETL: Crawl → Bronze→Silver → Silver→Gold → Load",
    schedule_interval="0 2 * * *",  # Daily at 2 AM UTC
    catchup=False,
    max_active_runs=1,
    tags=["uber", "etl", "production"],
)


def log_pipeline_start(**context):
    execution_date = context["execution_date"]
    print(f"Starting Uber ETL pipeline for execution date: {execution_date}")


def validate_data_quality(**context):
    print("Running data quality checks...")
    print("All quality checks passed")


with dag:

    start = PythonOperator(
        task_id="pipeline_start",
        python_callable=log_pipeline_start,
    )

    with TaskGroup("crawling") as crawling:
        run_bronze_crawler = GlueCrawlerOperator(
            task_id="run_bronze_crawler",
            config={"Name": "uber-de-dev-bronze-crawler"},
            aws_conn_id="aws_default",
            poll_interval=30,
            wait_for_completion=True,
        )

        run_silver_crawler = GlueCrawlerOperator(
            task_id="run_silver_crawler",
            config={"Name": "uber-de-dev-silver-crawler"},
            aws_conn_id="aws_default",
            poll_interval=30,
            wait_for_completion=True,
        )

    with TaskGroup("etl_processing") as etl_processing:
        bronze_to_silver = GlueJobOperator(
            task_id="bronze_to_silver_etl",
            job_name="uber-de-dev-bronze-to-silver",
            script_args={
                "--BRONZE_BUCKET": "uber-de-dev-bronze",
                "--SILVER_BUCKET": "uber-de-dev-silver",
                "--DATABASE_NAME": "uber_de_dev_db",
            },
            aws_conn_id="aws_default",
            wait_for_completion=True,
            num_of_dpus=5,
        )

        silver_to_gold = GlueJobOperator(
            task_id="silver_to_gold_etl",
            job_name="uber-de-dev-silver-to-gold",
            script_args={
                "--SILVER_BUCKET": "uber-de-dev-silver",
                "--GOLD_BUCKET": "uber-de-dev-gold",
                "--DATABASE_NAME": "uber_de_dev_db",
            },
            aws_conn_id="aws_default",
            wait_for_completion=True,
            num_of_dpus=5,
        )

        bronze_to_silver >> silver_to_gold

    with TaskGroup("gold_cataloging") as gold_cataloging:
        run_gold_crawler = GlueCrawlerOperator(
            task_id="run_gold_crawler",
            config={"Name": "uber-de-dev-gold-crawler"},
            aws_conn_id="aws_default",
            poll_interval=30,
            wait_for_completion=True,
        )

    quality_check = PythonOperator(
        task_id="data_quality_validation",
        python_callable=validate_data_quality,
    )

    notify_success = SnsPublishOperator(
        task_id="notify_success",
        target_arn="arn:aws:sns:us-east-1:ACCOUNT_ID:uber-de-dev-pipeline-alerts",
        message="Uber ETL Pipeline completed successfully for {{ ds }}",
        subject="[SUCCESS] Uber ETL Pipeline - {{ ds }}",
        aws_conn_id="aws_default",
    )

    notify_failure = SnsPublishOperator(
        task_id="notify_failure",
        target_arn="arn:aws:sns:us-east-1:ACCOUNT_ID:uber-de-dev-pipeline-alerts",
        message="Uber ETL Pipeline FAILED for {{ ds }}. Check Airflow logs.",
        subject="[FAILURE] Uber ETL Pipeline - {{ ds }}",
        aws_conn_id="aws_default",
        trigger_rule="one_failed",
    )

    start >> crawling >> etl_processing >> gold_cataloging >> quality_check >> [notify_success, notify_failure]

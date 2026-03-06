import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)

args = getResolvedOptions(sys.argv, [
    "JOB_NAME", "BRONZE_BUCKET", "SILVER_BUCKET", "DATABASE_NAME"
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

BRONZE_PATH = f"s3://{args['BRONZE_BUCKET']}/rides/"
SILVER_PATH = f"s3://{args['SILVER_BUCKET']}/rides/"

ride_schema = StructType([
    StructField("ride_id", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("rider_id", StringType(), False),
    StructField("driver_id", StringType(), False),
    StructField("pickup_latitude", DoubleType(), True),
    StructField("pickup_longitude", DoubleType(), True),
    StructField("dropoff_latitude", DoubleType(), True),
    StructField("dropoff_longitude", DoubleType(), True),
    StructField("ride_status", StringType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("surge_multiplier", DoubleType(), True),
    StructField("distance_miles", DoubleType(), True),
    StructField("duration_minutes", DoubleType(), True),
    StructField("payment_type", StringType(), True),
    StructField("vehicle_type", StringType(), True),
    StructField("city", StringType(), True),
    StructField("driver_rating", DoubleType(), True),
    StructField("rider_rating", DoubleType(), True),
    StructField("tip_amount", DoubleType(), True),
    StructField("weather_condition", StringType(), True),
    StructField("traffic_condition", StringType(), True),
])

print(f"Reading from Bronze layer: {BRONZE_PATH}")
raw_df = spark.read.schema(ride_schema).json(BRONZE_PATH)
print(f"Raw record count: {raw_df.count()}")

deduped_df = raw_df.dropDuplicates(["ride_id"])
print(f"After deduplication: {deduped_df.count()}")

cleaned_df = deduped_df.filter(
    (F.col("ride_id").isNotNull()) &
    (F.col("timestamp").isNotNull()) &
    (F.col("rider_id").isNotNull()) &
    (F.col("driver_id").isNotNull()) &
    (F.col("pickup_latitude").between(-90, 90)) &
    (F.col("pickup_longitude").between(-180, 180)) &
    (F.col("dropoff_latitude").between(-90, 90)) &
    (F.col("dropoff_longitude").between(-180, 180)) &
    (F.col("ride_status").isin("REQUESTED", "ACCEPTED", "IN_PROGRESS", "COMPLETED", "CANCELLED"))
)

cleaned_df = cleaned_df.withColumn(
    "fare_amount",
    F.when(F.col("fare_amount") < 0, F.lit(0.0)).otherwise(F.col("fare_amount"))
).withColumn(
    "tip_amount",
    F.when(F.col("tip_amount") < 0, F.lit(0.0)).otherwise(F.col("tip_amount"))
).withColumn(
    "surge_multiplier",
    F.when(F.col("surge_multiplier") < 1.0, F.lit(1.0))
     .when(F.col("surge_multiplier") > 5.0, F.lit(5.0))
     .otherwise(F.col("surge_multiplier"))
)

silver_df = cleaned_df.withColumn(
    "event_timestamp", F.to_timestamp("timestamp")
).withColumn(
    "event_date", F.to_date("event_timestamp")
).withColumn(
    "event_hour", F.hour("event_timestamp")
).withColumn(
    "event_day_of_week", F.dayofweek("event_timestamp")
).withColumn(
    "is_weekend", F.when(F.dayofweek("event_timestamp").isin(1, 7), True).otherwise(False)
).withColumn(
    "is_rush_hour", F.when(F.hour("event_timestamp").isin(7, 8, 9, 17, 18, 19), True).otherwise(False)
).withColumn(
    "total_charge", F.col("fare_amount") + F.col("tip_amount")
).withColumn(
    "fare_per_mile",
    F.when(F.col("distance_miles") > 0,
           F.round(F.col("fare_amount") / F.col("distance_miles"), 2))
     .otherwise(F.lit(0.0))
).withColumn(
    "speed_mph",
    F.when(F.col("duration_minutes") > 0,
           F.round(F.col("distance_miles") / (F.col("duration_minutes") / 60), 2))
     .otherwise(F.lit(0.0))
).withColumn(
    "processing_timestamp", F.current_timestamp()
)

print(f"Silver record count: {silver_df.count()}")
print(f"Writing to Silver layer: {SILVER_PATH}")

silver_df.write \
    .mode("overwrite") \
    .partitionBy("event_date", "city") \
    .parquet(SILVER_PATH)

print("Bronze → Silver ETL completed successfully")
job.commit()

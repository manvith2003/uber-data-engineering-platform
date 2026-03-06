import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, [
    "JOB_NAME", "SILVER_BUCKET", "GOLD_BUCKET", "DATABASE_NAME"
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

SILVER_PATH = f"s3://{args['SILVER_BUCKET']}/rides/"
GOLD_PATH = f"s3://{args['GOLD_BUCKET']}/"

print(f"Reading from Silver layer: {SILVER_PATH}")
silver_df = spark.read.parquet(SILVER_PATH)
print(f"Silver record count: {silver_df.count()}")

completed_rides = silver_df.filter(F.col("ride_status") == "COMPLETED")

# ========== FACT TABLE: fact_rides ==========
fact_rides = completed_rides.select(
    F.col("ride_id"),
    F.col("event_timestamp").alias("ride_timestamp"),
    F.col("event_date").alias("ride_date"),
    F.col("rider_id"),
    F.col("driver_id"),
    F.col("city"),
    F.col("vehicle_type"),
    F.col("payment_type"),
    F.col("pickup_latitude"),
    F.col("pickup_longitude"),
    F.col("dropoff_latitude"),
    F.col("dropoff_longitude"),
    F.col("distance_miles"),
    F.col("duration_minutes"),
    F.col("fare_amount"),
    F.col("tip_amount"),
    F.col("total_charge"),
    F.col("surge_multiplier"),
    F.col("fare_per_mile"),
    F.col("speed_mph"),
    F.col("driver_rating"),
    F.col("rider_rating"),
    F.col("weather_condition"),
    F.col("traffic_condition"),
    F.col("is_weekend"),
    F.col("is_rush_hour"),
    F.col("event_hour"),
    F.col("event_day_of_week"),
)

fact_rides.write.mode("overwrite") \
    .partitionBy("ride_date") \
    .parquet(f"{GOLD_PATH}fact_rides/")
print(f"fact_rides: {fact_rides.count()} records")

# ========== DIMENSION: dim_drivers ==========
driver_window = Window.partitionBy("driver_id")

dim_drivers = completed_rides.withColumn(
    "trip_count", F.count("ride_id").over(driver_window)
).withColumn(
    "total_revenue", F.sum("fare_amount").over(driver_window)
).withColumn(
    "avg_rating", F.avg("driver_rating").over(driver_window)
).withColumn(
    "avg_trip_distance", F.avg("distance_miles").over(driver_window)
).withColumn(
    "avg_trip_duration", F.avg("duration_minutes").over(driver_window)
).withColumn(
    "total_tips", F.sum("tip_amount").over(driver_window)
).withColumn(
    "first_ride", F.min("event_timestamp").over(driver_window)
).withColumn(
    "last_ride", F.max("event_timestamp").over(driver_window)
).withColumn(
    "primary_city", F.first("city").over(driver_window.orderBy(F.desc("event_timestamp")))
).dropDuplicates(["driver_id"]).select(
    "driver_id", "trip_count", "total_revenue", "avg_rating",
    "avg_trip_distance", "avg_trip_duration", "total_tips",
    "first_ride", "last_ride", "primary_city"
)

dim_drivers.write.mode("overwrite").parquet(f"{GOLD_PATH}dim_drivers/")
print(f"dim_drivers: {dim_drivers.count()} records")

# ========== DIMENSION: dim_riders ==========
rider_window = Window.partitionBy("rider_id")

dim_riders = completed_rides.withColumn(
    "trip_count", F.count("ride_id").over(rider_window)
).withColumn(
    "total_spent", F.sum("total_charge").over(rider_window)
).withColumn(
    "avg_rating", F.avg("rider_rating").over(rider_window)
).withColumn(
    "avg_fare", F.avg("fare_amount").over(rider_window)
).withColumn(
    "preferred_vehicle", F.first("vehicle_type").over(rider_window.orderBy(F.desc("event_timestamp")))
).withColumn(
    "preferred_payment", F.first("payment_type").over(rider_window.orderBy(F.desc("event_timestamp")))
).withColumn(
    "first_ride", F.min("event_timestamp").over(rider_window)
).withColumn(
    "last_ride", F.max("event_timestamp").over(rider_window)
).dropDuplicates(["rider_id"]).select(
    "rider_id", "trip_count", "total_spent", "avg_rating", "avg_fare",
    "preferred_vehicle", "preferred_payment", "first_ride", "last_ride"
)

dim_riders.write.mode("overwrite").parquet(f"{GOLD_PATH}dim_riders/")
print(f"dim_riders: {dim_riders.count()} records")

# ========== AGGREGATION: agg_daily_city_metrics ==========
agg_daily = completed_rides.groupBy("event_date", "city").agg(
    F.count("ride_id").alias("total_rides"),
    F.sum("fare_amount").alias("total_revenue"),
    F.avg("fare_amount").alias("avg_fare"),
    F.avg("distance_miles").alias("avg_distance"),
    F.avg("duration_minutes").alias("avg_duration"),
    F.avg("surge_multiplier").alias("avg_surge"),
    F.sum("tip_amount").alias("total_tips"),
    F.avg("driver_rating").alias("avg_driver_rating"),
    F.countDistinct("driver_id").alias("active_drivers"),
    F.countDistinct("rider_id").alias("active_riders"),
    F.avg("speed_mph").alias("avg_speed"),
)

agg_daily.write.mode("overwrite") \
    .partitionBy("event_date") \
    .parquet(f"{GOLD_PATH}agg_daily_city_metrics/")
print(f"agg_daily_city_metrics: {agg_daily.count()} records")

# ========== AGGREGATION: agg_hourly_demand ==========
agg_hourly = silver_df.groupBy("event_date", "event_hour", "city").agg(
    F.count("ride_id").alias("total_requests"),
    F.count(F.when(F.col("ride_status") == "COMPLETED", 1)).alias("completed"),
    F.count(F.when(F.col("ride_status") == "CANCELLED", 1)).alias("cancelled"),
    F.avg("surge_multiplier").alias("avg_surge"),
    F.max("surge_multiplier").alias("max_surge"),
).withColumn(
    "completion_rate",
    F.round(F.col("completed") / F.col("total_requests") * 100, 2)
)

agg_hourly.write.mode("overwrite") \
    .partitionBy("event_date") \
    .parquet(f"{GOLD_PATH}agg_hourly_demand/")
print(f"agg_hourly_demand: {agg_hourly.count()} records")

print("Silver → Gold ETL completed successfully")
job.commit()

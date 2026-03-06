from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType
import math
import sys

spark = SparkSession.builder \
    .appName("UberHeavyAggregation") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .config("spark.sql.shuffle.partitions", "200") \
    .enableHiveSupport() \
    .getOrCreate()

SILVER_BUCKET = sys.argv[1] if len(sys.argv) > 1 else "uber-de-dev-silver"
GOLD_BUCKET = sys.argv[2] if len(sys.argv) > 2 else "uber-de-dev-gold"

SILVER_PATH = f"s3://{SILVER_BUCKET}/rides/"
GOLD_PATH = f"s3://{GOLD_BUCKET}/"


@F.udf(returnType=DoubleType())
def haversine_udf(lat1, lon1, lat2, lon2):
    if None in (lat1, lon1, lat2, lon2):
        return None
    lat1, lon1, lat2, lon2 = map(math.radians, [lat1, lon1, lat2, lon2])
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    return 2 * 3956 * math.asin(math.sqrt(a))


print("Reading Silver layer data...")
rides = spark.read.parquet(SILVER_PATH)
rides.cache()
print(f"Total records: {rides.count()}")

# ---------- Geospatial Grid Analysis ----------
GRID_SIZE = 0.01  # ~1km grid cells

geo_df = rides.filter(F.col("ride_status") == "COMPLETED").withColumn(
    "pickup_grid_lat", F.round(F.col("pickup_latitude") / GRID_SIZE) * GRID_SIZE
).withColumn(
    "pickup_grid_lon", F.round(F.col("pickup_longitude") / GRID_SIZE) * GRID_SIZE
).withColumn(
    "dropoff_grid_lat", F.round(F.col("dropoff_latitude") / GRID_SIZE) * GRID_SIZE
).withColumn(
    "dropoff_grid_lon", F.round(F.col("dropoff_longitude") / GRID_SIZE) * GRID_SIZE
)

pickup_hotspots = geo_df.groupBy(
    "city", "pickup_grid_lat", "pickup_grid_lon", "event_hour"
).agg(
    F.count("ride_id").alias("pickup_count"),
    F.avg("surge_multiplier").alias("avg_surge"),
    F.avg("fare_amount").alias("avg_fare"),
    F.avg("duration_minutes").alias("avg_wait_time"),
).withColumn(
    "demand_rank",
    F.dense_rank().over(
        Window.partitionBy("city", "event_hour").orderBy(F.desc("pickup_count"))
    )
)

pickup_hotspots.write.mode("overwrite") \
    .partitionBy("city") \
    .parquet(f"{GOLD_PATH}geo_pickup_hotspots/")
print(f"Pickup hotspots: {pickup_hotspots.count()} grid cells")

# ---------- Route Popularity Analysis ----------
routes = geo_df.groupBy(
    "city",
    "pickup_grid_lat", "pickup_grid_lon",
    "dropoff_grid_lat", "dropoff_grid_lon"
).agg(
    F.count("ride_id").alias("trip_count"),
    F.avg("fare_amount").alias("avg_fare"),
    F.avg("distance_miles").alias("avg_distance"),
    F.avg("duration_minutes").alias("avg_duration"),
    F.avg("surge_multiplier").alias("avg_surge"),
).filter(F.col("trip_count") > 5)

routes = routes.withColumn(
    "route_rank",
    F.dense_rank().over(
        Window.partitionBy("city").orderBy(F.desc("trip_count"))
    )
)

routes.write.mode("overwrite") \
    .partitionBy("city") \
    .parquet(f"{GOLD_PATH}geo_popular_routes/")
print(f"Popular routes: {routes.count()} routes")

# ---------- Driver Performance Scoring ----------
driver_perf = rides.filter(F.col("ride_status") == "COMPLETED").groupBy("driver_id").agg(
    F.count("ride_id").alias("total_trips"),
    F.avg("driver_rating").alias("avg_rating"),
    F.sum("fare_amount").alias("total_revenue"),
    F.avg("fare_amount").alias("avg_fare"),
    F.sum("tip_amount").alias("total_tips"),
    F.avg("distance_miles").alias("avg_distance"),
    F.avg("speed_mph").alias("avg_speed"),
    F.stddev("fare_amount").alias("fare_stddev"),
    F.min("event_timestamp").alias("first_trip"),
    F.max("event_timestamp").alias("last_trip"),
    F.countDistinct("city").alias("cities_served"),
)

driver_perf = driver_perf.withColumn(
    "tip_rate", F.round(F.col("total_tips") / F.col("total_revenue") * 100, 2)
).withColumn(
    "performance_score",
    F.round(
        (F.col("avg_rating") / 5.0 * 40) +
        (F.least(F.col("total_trips") / 1000.0, F.lit(1.0)) * 30) +
        (F.col("tip_rate") / 20.0 * 15) +
        (F.col("cities_served") / 5.0 * 15),
        2
    )
).withColumn(
    "tier",
    F.when(F.col("performance_score") >= 80, "PLATINUM")
     .when(F.col("performance_score") >= 60, "GOLD")
     .when(F.col("performance_score") >= 40, "SILVER")
     .otherwise("BRONZE")
)

driver_perf.write.mode("overwrite").parquet(f"{GOLD_PATH}driver_performance/")
print(f"Driver performance: {driver_perf.count()} drivers")

# ---------- Time Series Features for ML ----------
ts_features = rides.filter(F.col("ride_status") == "COMPLETED").groupBy(
    "event_date", "event_hour", "city"
).agg(
    F.count("ride_id").alias("ride_count"),
    F.avg("fare_amount").alias("avg_fare"),
    F.avg("surge_multiplier").alias("avg_surge"),
    F.avg("distance_miles").alias("avg_distance"),
    F.avg("duration_minutes").alias("avg_duration"),
    F.stddev("fare_amount").alias("fare_volatility"),
)

ts_window = Window.partitionBy("city").orderBy("event_date", "event_hour")
ts_features = ts_features.withColumn(
    "ride_count_lag1h", F.lag("ride_count", 1).over(ts_window)
).withColumn(
    "ride_count_lag24h", F.lag("ride_count", 24).over(ts_window)
).withColumn(
    "avg_fare_ma_6h", F.avg("avg_fare").over(
        ts_window.rowsBetween(-6, 0)
    )
).withColumn(
    "surge_trend",
    F.col("avg_surge") - F.lag("avg_surge", 1).over(ts_window)
)

ts_features.write.mode("overwrite") \
    .partitionBy("city") \
    .parquet(f"{GOLD_PATH}ml_time_series_features/")
print(f"ML features: {ts_features.count()} records")

rides.unpersist()
print("Heavy aggregation job completed successfully")
spark.stop()

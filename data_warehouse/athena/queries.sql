-- Athena: Serverless SQL Analytics on S3 via Glue Data Catalog
-- No infrastructure to manage - pay per query

-- ============================================================
-- Query Bronze Layer (Raw Data)
-- ============================================================
SELECT
    city,
    ride_status,
    COUNT(*) AS event_count
FROM uber_de_dev_db.rides
WHERE year = '2024' AND month = '06'
GROUP BY city, ride_status
ORDER BY event_count DESC;

-- ============================================================
-- Query Silver Layer (Cleaned Data) with Partitions
-- ============================================================
SELECT
    city,
    event_date,
    COUNT(*) AS total_rides,
    AVG(fare_amount) AS avg_fare,
    AVG(surge_multiplier) AS avg_surge,
    SUM(fare_amount) AS total_revenue,
    AVG(distance_miles) AS avg_distance,
    COUNT(DISTINCT driver_id) AS unique_drivers
FROM uber_de_dev_db.silver_rides
WHERE event_date BETWEEN DATE '2024-01-01' AND DATE '2024-06-30'
  AND city = 'New York'
GROUP BY city, event_date
ORDER BY event_date;

-- ============================================================
-- CTAS: Create Optimized Table (Iceberg/Parquet)
-- ============================================================
CREATE TABLE uber_de_dev_db.monthly_summary
WITH (
    format = 'PARQUET',
    external_location = 's3://uber-de-dev-gold/athena_results/monthly_summary/',
    partitioned_by = ARRAY['year', 'month']
) AS
SELECT
    city,
    vehicle_type,
    COUNT(*) AS total_rides,
    SUM(fare_amount) AS total_revenue,
    AVG(fare_amount) AS avg_fare,
    AVG(surge_multiplier) AS avg_surge,
    AVG(driver_rating) AS avg_driver_rating,
    SUM(tip_amount) AS total_tips,
    EXTRACT(YEAR FROM event_date) AS year,
    EXTRACT(MONTH FROM event_date) AS month
FROM uber_de_dev_db.silver_rides
WHERE ride_status = 'COMPLETED'
GROUP BY city, vehicle_type, EXTRACT(YEAR FROM event_date), EXTRACT(MONTH FROM event_date);

-- ============================================================
-- Window Functions: Running Totals & Rankings
-- ============================================================
SELECT
    city,
    event_date,
    total_rides,
    SUM(total_rides) OVER (
        PARTITION BY city
        ORDER BY event_date
        ROWS UNBOUNDED PRECEDING
    ) AS cumulative_rides,
    AVG(total_rides) OVER (
        PARTITION BY city
        ORDER BY event_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS rolling_7day_avg,
    RANK() OVER (
        PARTITION BY EXTRACT(MONTH FROM event_date)
        ORDER BY total_rides DESC
    ) AS monthly_rank
FROM (
    SELECT
        city,
        event_date,
        COUNT(*) AS total_rides
    FROM uber_de_dev_db.silver_rides
    WHERE ride_status = 'COMPLETED'
    GROUP BY city, event_date
)
ORDER BY city, event_date;

-- ============================================================
-- Geospatial Query: Pickup Heatmap Data
-- ============================================================
SELECT
    ROUND(pickup_latitude, 2) AS lat_grid,
    ROUND(pickup_longitude, 2) AS lon_grid,
    city,
    COUNT(*) AS pickup_count,
    AVG(fare_amount) AS avg_fare,
    AVG(surge_multiplier) AS avg_surge
FROM uber_de_dev_db.silver_rides
WHERE event_date >= DATE '2024-01-01'
  AND ride_status = 'COMPLETED'
GROUP BY ROUND(pickup_latitude, 2), ROUND(pickup_longitude, 2), city
HAVING COUNT(*) > 10
ORDER BY pickup_count DESC
LIMIT 500;

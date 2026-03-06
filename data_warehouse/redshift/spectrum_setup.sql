-- Redshift Spectrum: Query S3 Silver/Gold layers directly
-- No data movement required - queries data in place on S3

SET search_path TO uber_analytics;

-- Create external schema pointing to Glue Data Catalog
CREATE EXTERNAL SCHEMA IF NOT EXISTS spectrum_schema
FROM DATA CATALOG
DATABASE 'uber_de_dev_db'
IAM_ROLE 'arn:aws:iam::ACCOUNT_ID:role/uber-de-dev-redshift-role'
CREATE EXTERNAL DATABASE IF NOT EXISTS;

-- Query Silver layer directly (partitioned by date and city)
SELECT
    city,
    event_date,
    COUNT(*) AS ride_count,
    AVG(fare_amount) AS avg_fare,
    AVG(surge_multiplier) AS avg_surge
FROM spectrum_schema.rides
WHERE event_date >= '2024-01-01'
  AND city = 'New York'
GROUP BY city, event_date
ORDER BY event_date;

-- Join Spectrum (external S3) with local Redshift tables
SELECT
    s.city,
    s.event_date,
    COUNT(s.ride_id) AS total_rides,
    d.performance_tier,
    AVG(s.fare_amount) AS avg_fare
FROM spectrum_schema.rides s
JOIN uber_analytics.dim_drivers d ON s.driver_id = d.driver_id
WHERE s.event_date >= '2024-06-01'
GROUP BY s.city, s.event_date, d.performance_tier
ORDER BY s.city, s.event_date;

-- Federated query: aggregate across Gold layer aggregations on S3
SELECT
    city,
    SUM(total_rides) AS rides,
    AVG(avg_fare) AS avg_fare,
    AVG(avg_surge) AS avg_surge,
    SUM(total_revenue) AS revenue,
    AVG(avg_driver_rating) AS avg_rating
FROM spectrum_schema.agg_daily_city_metrics
WHERE event_date BETWEEN '2024-01-01' AND '2024-12-31'
GROUP BY city
ORDER BY revenue DESC;

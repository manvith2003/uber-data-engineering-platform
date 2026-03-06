-- Redshift COPY Commands: Load Gold layer from S3
-- Run after Silver → Gold ETL completes

SET search_path TO uber_analytics;

-- Load fact_rides from S3 Gold layer
COPY fact_rides
FROM 's3://uber-de-dev-gold/fact_rides/'
IAM_ROLE 'arn:aws:iam::ACCOUNT_ID:role/uber-de-dev-redshift-role'
FORMAT AS PARQUET
SERIALIZETOJSON;

-- Load dim_drivers
COPY dim_drivers
FROM 's3://uber-de-dev-gold/dim_drivers/'
IAM_ROLE 'arn:aws:iam::ACCOUNT_ID:role/uber-de-dev-redshift-role'
FORMAT AS PARQUET;

-- Load dim_riders
COPY dim_riders
FROM 's3://uber-de-dev-gold/dim_riders/'
IAM_ROLE 'arn:aws:iam::ACCOUNT_ID:role/uber-de-dev-redshift-role'
FORMAT AS PARQUET;

-- Generate dim_time for 2020-2030
INSERT INTO dim_time
SELECT
    CAST(TO_CHAR(datum, 'YYYYMMDD') AS INTEGER) AS time_key,
    datum AS full_date,
    EXTRACT(YEAR FROM datum) AS year,
    EXTRACT(QUARTER FROM datum) AS quarter,
    EXTRACT(MONTH FROM datum) AS month,
    TO_CHAR(datum, 'Month') AS month_name,
    EXTRACT(WEEK FROM datum) AS week_of_year,
    EXTRACT(DAY FROM datum) AS day_of_month,
    EXTRACT(DOW FROM datum) AS day_of_week,
    TO_CHAR(datum, 'Day') AS day_name,
    CASE WHEN EXTRACT(DOW FROM datum) IN (0, 6) THEN TRUE ELSE FALSE END AS is_weekend,
    FALSE AS is_holiday
FROM (
    SELECT '2020-01-01'::DATE + n AS datum
    FROM (SELECT ROW_NUMBER() OVER () - 1 AS n FROM stl_scan LIMIT 4018) seq
) dates
WHERE datum <= '2030-12-31';

-- Analyze tables after load
ANALYZE fact_rides;
ANALYZE dim_drivers;
ANALYZE dim_riders;
ANALYZE dim_time;

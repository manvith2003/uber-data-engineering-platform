-- Snowflake Setup: Warehouse, Database, Schemas, External Stage
-- Connects to S3 Gold layer for analytics

-- ============================================================
-- WAREHOUSE & DATABASE
-- ============================================================
CREATE WAREHOUSE IF NOT EXISTS UBER_DE_WH
    WITH WAREHOUSE_SIZE = 'SMALL'
    AUTO_SUSPEND = 300
    AUTO_RESUME = TRUE
    MIN_CLUSTER_COUNT = 1
    MAX_CLUSTER_COUNT = 3
    SCALING_POLICY = 'STANDARD'
    INITIALLY_SUSPENDED = TRUE;

CREATE DATABASE IF NOT EXISTS UBER_ANALYTICS;

USE DATABASE UBER_ANALYTICS;

CREATE SCHEMA IF NOT EXISTS RAW;
CREATE SCHEMA IF NOT EXISTS STAGING;
CREATE SCHEMA IF NOT EXISTS ANALYTICS;

-- ============================================================
-- STORAGE INTEGRATION (S3 Access)
-- ============================================================
CREATE OR REPLACE STORAGE INTEGRATION uber_s3_integration
    TYPE = EXTERNAL_STAGE
    STORAGE_PROVIDER = 'S3'
    ENABLED = TRUE
    STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::ACCOUNT_ID:role/uber-snowflake-role'
    STORAGE_ALLOWED_LOCATIONS = (
        's3://uber-de-dev-gold/',
        's3://uber-de-dev-silver/'
    );

DESC INTEGRATION uber_s3_integration;

-- ============================================================
-- EXTERNAL STAGES
-- ============================================================
USE SCHEMA RAW;

CREATE OR REPLACE STAGE gold_stage
    STORAGE_INTEGRATION = uber_s3_integration
    URL = 's3://uber-de-dev-gold/'
    FILE_FORMAT = (TYPE = 'PARQUET');

CREATE OR REPLACE STAGE silver_stage
    STORAGE_INTEGRATION = uber_s3_integration
    URL = 's3://uber-de-dev-silver/'
    FILE_FORMAT = (TYPE = 'PARQUET');

-- ============================================================
-- RAW TABLES
-- ============================================================
CREATE OR REPLACE TABLE RAW.fact_rides (
    ride_id             STRING,
    ride_timestamp      TIMESTAMP_NTZ,
    ride_date           DATE,
    rider_id            STRING,
    driver_id           STRING,
    city                STRING,
    vehicle_type        STRING,
    payment_type        STRING,
    pickup_latitude     FLOAT,
    pickup_longitude    FLOAT,
    dropoff_latitude    FLOAT,
    dropoff_longitude   FLOAT,
    distance_miles      FLOAT,
    duration_minutes    FLOAT,
    fare_amount         FLOAT,
    tip_amount          FLOAT,
    total_charge        FLOAT,
    surge_multiplier    FLOAT,
    fare_per_mile       FLOAT,
    speed_mph           FLOAT,
    driver_rating       FLOAT,
    rider_rating        FLOAT,
    weather_condition   STRING,
    traffic_condition   STRING,
    is_weekend          BOOLEAN,
    is_rush_hour        BOOLEAN,
    event_hour          INTEGER,
    event_day_of_week   INTEGER,
    _loaded_at          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE RAW.dim_drivers (
    driver_id           STRING,
    total_trips         INTEGER,
    total_revenue       FLOAT,
    avg_rating          FLOAT,
    avg_trip_distance   FLOAT,
    avg_trip_duration   FLOAT,
    total_tips          FLOAT,
    first_ride          TIMESTAMP_NTZ,
    last_ride           TIMESTAMP_NTZ,
    primary_city        STRING,
    _loaded_at          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- ============================================================
-- LOAD DATA FROM STAGE
-- ============================================================
COPY INTO RAW.fact_rides
FROM @gold_stage/fact_rides/
FILE_FORMAT = (TYPE = 'PARQUET')
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

COPY INTO RAW.dim_drivers
FROM @gold_stage/dim_drivers/
FILE_FORMAT = (TYPE = 'PARQUET')
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

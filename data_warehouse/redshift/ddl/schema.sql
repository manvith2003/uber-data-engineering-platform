-- Uber Analytics Data Warehouse - Redshift Star Schema
-- Database: uber_analytics

-- ============================================================
-- SCHEMA CREATION
-- ============================================================
CREATE SCHEMA IF NOT EXISTS uber_analytics;
SET search_path TO uber_analytics;

-- ============================================================
-- DIMENSION TABLES
-- ============================================================

CREATE TABLE IF NOT EXISTS dim_time (
    time_key            INTEGER         NOT NULL ENCODE az64,
    full_date           DATE            NOT NULL,
    year                SMALLINT        NOT NULL ENCODE az64,
    quarter             SMALLINT        NOT NULL ENCODE az64,
    month               SMALLINT        NOT NULL ENCODE az64,
    month_name          VARCHAR(10)     NOT NULL ENCODE lzo,
    week_of_year        SMALLINT        NOT NULL ENCODE az64,
    day_of_month        SMALLINT        NOT NULL ENCODE az64,
    day_of_week         SMALLINT        NOT NULL ENCODE az64,
    day_name            VARCHAR(10)     NOT NULL ENCODE lzo,
    is_weekend          BOOLEAN         NOT NULL,
    is_holiday          BOOLEAN         DEFAULT FALSE,
    PRIMARY KEY (time_key)
)
DISTSTYLE ALL
SORTKEY (full_date);

CREATE TABLE IF NOT EXISTS dim_locations (
    location_key        INTEGER         IDENTITY(1,1) NOT NULL ENCODE az64,
    city                VARCHAR(64)     NOT NULL ENCODE lzo,
    grid_latitude       DECIMAL(10,6)   ENCODE az64,
    grid_longitude      DECIMAL(10,6)   ENCODE az64,
    zone_name           VARCHAR(128)    ENCODE lzo,
    borough             VARCHAR(64)     ENCODE lzo,
    PRIMARY KEY (location_key)
)
DISTSTYLE ALL
SORTKEY (city);

CREATE TABLE IF NOT EXISTS dim_drivers (
    driver_id           VARCHAR(32)     NOT NULL ENCODE lzo,
    total_trips         INTEGER         ENCODE az64,
    total_revenue       DECIMAL(12,2)   ENCODE az64,
    avg_rating          DECIMAL(3,2)    ENCODE az64,
    avg_trip_distance   DECIMAL(8,2)    ENCODE az64,
    avg_trip_duration   DECIMAL(8,2)    ENCODE az64,
    total_tips          DECIMAL(10,2)   ENCODE az64,
    tip_rate            DECIMAL(5,2)    ENCODE az64,
    performance_tier    VARCHAR(16)     ENCODE lzo,
    first_ride_date     TIMESTAMP       ENCODE az64,
    last_ride_date      TIMESTAMP       ENCODE az64,
    primary_city        VARCHAR(64)     ENCODE lzo,
    cities_served       SMALLINT        ENCODE az64,
    PRIMARY KEY (driver_id)
)
DISTSTYLE ALL
SORTKEY (driver_id);

CREATE TABLE IF NOT EXISTS dim_riders (
    rider_id            VARCHAR(32)     NOT NULL ENCODE lzo,
    total_trips         INTEGER         ENCODE az64,
    total_spent         DECIMAL(12,2)   ENCODE az64,
    avg_rating          DECIMAL(3,2)    ENCODE az64,
    avg_fare            DECIMAL(8,2)    ENCODE az64,
    preferred_vehicle   VARCHAR(32)     ENCODE lzo,
    preferred_payment   VARCHAR(32)     ENCODE lzo,
    first_ride_date     TIMESTAMP       ENCODE az64,
    last_ride_date      TIMESTAMP       ENCODE az64,
    PRIMARY KEY (rider_id)
)
DISTSTYLE ALL
SORTKEY (rider_id);

CREATE TABLE IF NOT EXISTS dim_vehicle_types (
    vehicle_type        VARCHAR(32)     NOT NULL ENCODE lzo,
    base_fare           DECIMAL(6,2)    ENCODE az64,
    per_mile_rate       DECIMAL(6,2)    ENCODE az64,
    per_minute_rate     DECIMAL(6,2)    ENCODE az64,
    max_passengers      SMALLINT        ENCODE az64,
    category            VARCHAR(32)     ENCODE lzo,
    PRIMARY KEY (vehicle_type)
)
DISTSTYLE ALL;

-- ============================================================
-- FACT TABLE
-- ============================================================

CREATE TABLE IF NOT EXISTS fact_rides (
    ride_id             VARCHAR(32)     NOT NULL ENCODE lzo,
    ride_timestamp      TIMESTAMP       NOT NULL ENCODE az64,
    time_key            INTEGER         NOT NULL ENCODE az64 REFERENCES dim_time(time_key),
    rider_id            VARCHAR(32)     NOT NULL ENCODE lzo REFERENCES dim_riders(rider_id),
    driver_id           VARCHAR(32)     NOT NULL ENCODE lzo REFERENCES dim_drivers(driver_id),
    vehicle_type        VARCHAR(32)     ENCODE lzo REFERENCES dim_vehicle_types(vehicle_type),
    pickup_location_key INTEGER         ENCODE az64 REFERENCES dim_locations(location_key),
    dropoff_location_key INTEGER        ENCODE az64 REFERENCES dim_locations(location_key),
    pickup_latitude     DECIMAL(10,6)   ENCODE az64,
    pickup_longitude    DECIMAL(10,6)   ENCODE az64,
    dropoff_latitude    DECIMAL(10,6)   ENCODE az64,
    dropoff_longitude   DECIMAL(10,6)   ENCODE az64,
    distance_miles      DECIMAL(8,2)    ENCODE az64,
    duration_minutes    DECIMAL(8,2)    ENCODE az64,
    fare_amount         DECIMAL(10,2)   ENCODE az64,
    tip_amount          DECIMAL(8,2)    ENCODE az64,
    total_charge        DECIMAL(10,2)   ENCODE az64,
    surge_multiplier    DECIMAL(4,2)    ENCODE az64,
    fare_per_mile       DECIMAL(8,2)    ENCODE az64,
    speed_mph           DECIMAL(6,2)    ENCODE az64,
    payment_type        VARCHAR(32)     ENCODE lzo,
    weather_condition   VARCHAR(16)     ENCODE lzo,
    traffic_condition   VARCHAR(16)     ENCODE lzo,
    driver_rating       DECIMAL(3,1)    ENCODE az64,
    rider_rating        DECIMAL(3,1)    ENCODE az64,
    ride_status         VARCHAR(16)     ENCODE lzo,
    is_weekend          BOOLEAN,
    is_rush_hour        BOOLEAN,
    PRIMARY KEY (ride_id)
)
DISTKEY (city)
SORTKEY (ride_timestamp, city)
;

ALTER TABLE fact_rides ADD COLUMN city VARCHAR(64) ENCODE lzo;

-- ============================================================
-- POPULATE dim_vehicle_types
-- ============================================================

INSERT INTO dim_vehicle_types VALUES
    ('UberX',       2.50, 1.75, 0.35, 4, 'Economy'),
    ('UberXL',      3.85, 2.85, 0.50, 6, 'Economy'),
    ('UberBlack',   7.00, 3.75, 0.65, 4, 'Premium'),
    ('UberPool',    1.50, 1.00, 0.20, 2, 'Shared'),
    ('UberComfort', 3.50, 2.10, 0.40, 4, 'Comfort'),
    ('UberGreen',   2.75, 1.85, 0.35, 4, 'Eco');

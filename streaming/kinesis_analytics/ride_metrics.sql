-- Kinesis Data Analytics SQL for Real-Time Ride Metrics
-- This runs on Amazon Kinesis Data Analytics (SQL Application)

-- Create input stream from Kinesis
CREATE OR REPLACE STREAM "RIDE_INPUT_STREAM" (
    "ride_id"           VARCHAR(32),
    "timestamp"         TIMESTAMP,
    "rider_id"          VARCHAR(32),
    "driver_id"         VARCHAR(32),
    "city"              VARCHAR(64),
    "vehicle_type"      VARCHAR(32),
    "fare_amount"       DOUBLE,
    "surge_multiplier"  DOUBLE,
    "distance_miles"    DOUBLE,
    "duration_minutes"  DOUBLE,
    "ride_status"       VARCHAR(16),
    "weather_condition" VARCHAR(16),
    "traffic_condition" VARCHAR(16)
);

-- Rides per minute per city (1-minute tumbling window)
CREATE OR REPLACE STREAM "RIDES_PER_MINUTE" (
    "city"              VARCHAR(64),
    "window_end"        TIMESTAMP,
    "ride_count"        INTEGER,
    "completed_rides"   INTEGER,
    "cancelled_rides"   INTEGER,
    "avg_fare"          DOUBLE,
    "max_surge"         DOUBLE,
    "avg_distance"      DOUBLE
);

CREATE OR REPLACE PUMP "RIDES_PER_MINUTE_PUMP" AS
INSERT INTO "RIDES_PER_MINUTE"
SELECT STREAM
    "city",
    STEP("RIDE_INPUT_STREAM".ROWTIME BY INTERVAL '1' MINUTE) AS "window_end",
    COUNT(*) AS "ride_count",
    COUNT(CASE WHEN "ride_status" = 'COMPLETED' THEN 1 END) AS "completed_rides",
    COUNT(CASE WHEN "ride_status" = 'CANCELLED' THEN 1 END) AS "cancelled_rides",
    AVG("fare_amount") AS "avg_fare",
    MAX("surge_multiplier") AS "max_surge",
    AVG("distance_miles") AS "avg_distance"
FROM "RIDE_INPUT_STREAM"
GROUP BY
    "city",
    STEP("RIDE_INPUT_STREAM".ROWTIME BY INTERVAL '1' MINUTE);

-- Surge hotspot detection (sliding 5-min window)
CREATE OR REPLACE STREAM "SURGE_HOTSPOTS" (
    "city"             VARCHAR(64),
    "window_end"       TIMESTAMP,
    "avg_surge"        DOUBLE,
    "max_surge"        DOUBLE,
    "ride_count"       INTEGER,
    "is_hotspot"       BOOLEAN
);

CREATE OR REPLACE PUMP "SURGE_HOTSPOT_PUMP" AS
INSERT INTO "SURGE_HOTSPOTS"
SELECT STREAM
    "city",
    STEP("RIDE_INPUT_STREAM".ROWTIME BY INTERVAL '5' MINUTE) AS "window_end",
    AVG("surge_multiplier") AS "avg_surge",
    MAX("surge_multiplier") AS "max_surge",
    COUNT(*) AS "ride_count",
    CASE WHEN AVG("surge_multiplier") > 2.0 THEN true ELSE false END AS "is_hotspot"
FROM "RIDE_INPUT_STREAM"
GROUP BY
    "city",
    STEP("RIDE_INPUT_STREAM".ROWTIME BY INTERVAL '5' MINUTE)
HAVING AVG("surge_multiplier") > 1.5;

-- Revenue by vehicle type (5-min tumbling window)
CREATE OR REPLACE STREAM "REVENUE_BY_VEHICLE" (
    "vehicle_type"     VARCHAR(32),
    "window_end"       TIMESTAMP,
    "total_revenue"    DOUBLE,
    "ride_count"       INTEGER,
    "avg_fare"         DOUBLE,
    "avg_distance"     DOUBLE,
    "avg_duration"     DOUBLE
);

CREATE OR REPLACE PUMP "REVENUE_VEHICLE_PUMP" AS
INSERT INTO "REVENUE_BY_VEHICLE"
SELECT STREAM
    "vehicle_type",
    STEP("RIDE_INPUT_STREAM".ROWTIME BY INTERVAL '5' MINUTE) AS "window_end",
    SUM("fare_amount") AS "total_revenue",
    COUNT(*) AS "ride_count",
    AVG("fare_amount") AS "avg_fare",
    AVG("distance_miles") AS "avg_distance",
    AVG("duration_minutes") AS "avg_duration"
FROM "RIDE_INPUT_STREAM"
WHERE "ride_status" = 'COMPLETED'
GROUP BY
    "vehicle_type",
    STEP("RIDE_INPUT_STREAM".ROWTIME BY INTERVAL '5' MINUTE);

-- Weather impact analysis (10-min window)
CREATE OR REPLACE STREAM "WEATHER_IMPACT" (
    "weather_condition" VARCHAR(16),
    "window_end"        TIMESTAMP,
    "ride_count"        INTEGER,
    "avg_surge"         DOUBLE,
    "avg_fare"          DOUBLE,
    "cancellation_rate" DOUBLE
);

CREATE OR REPLACE PUMP "WEATHER_IMPACT_PUMP" AS
INSERT INTO "WEATHER_IMPACT"
SELECT STREAM
    "weather_condition",
    STEP("RIDE_INPUT_STREAM".ROWTIME BY INTERVAL '10' MINUTE) AS "window_end",
    COUNT(*) AS "ride_count",
    AVG("surge_multiplier") AS "avg_surge",
    AVG("fare_amount") AS "avg_fare",
    CAST(COUNT(CASE WHEN "ride_status" = 'CANCELLED' THEN 1 END) AS DOUBLE) /
        NULLIF(CAST(COUNT(*) AS DOUBLE), 0) AS "cancellation_rate"
FROM "RIDE_INPUT_STREAM"
GROUP BY
    "weather_condition",
    STEP("RIDE_INPUT_STREAM".ROWTIME BY INTERVAL '10' MINUTE);

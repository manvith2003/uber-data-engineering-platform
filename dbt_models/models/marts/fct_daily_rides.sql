{{ config(
    materialized='table',
    sort='ride_date',
    dist='city'
) }}

WITH ride_metrics AS (
    SELECT * FROM {{ ref('int_ride_metrics') }}
),

daily_rides AS (
    SELECT
        ride_date,
        city,

        -- Volume metrics
        COUNT(*) AS total_rides,
        COUNT(DISTINCT rider_id) AS unique_riders,
        COUNT(DISTINCT driver_id) AS unique_drivers,

        -- Revenue metrics
        SUM(fare_amount) AS total_revenue,
        SUM(tip_amount) AS total_tips,
        SUM(total_charge) AS total_charges,
        AVG(fare_amount) AS avg_fare,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY fare_amount) AS median_fare,

        -- Distance & duration
        AVG(distance_miles) AS avg_distance,
        SUM(distance_miles) AS total_distance,
        AVG(duration_minutes) AS avg_duration,

        -- Surge metrics
        AVG(surge_multiplier) AS avg_surge,
        MAX(surge_multiplier) AS max_surge,
        SUM(CASE WHEN is_high_surge THEN 1 ELSE 0 END) AS high_surge_rides,

        -- Vehicle distribution
        SUM(CASE WHEN vehicle_type = 'UberX' THEN 1 ELSE 0 END) AS uberx_rides,
        SUM(CASE WHEN vehicle_type = 'UberPool' THEN 1 ELSE 0 END) AS pool_rides,
        SUM(CASE WHEN vehicle_type = 'UberBlack' THEN 1 ELSE 0 END) AS black_rides,

        -- Quality metrics
        AVG(driver_rating) AS avg_driver_rating,
        AVG(rider_rating) AS avg_rider_rating,

        -- Trip categories
        SUM(CASE WHEN trip_category = 'SHORT' THEN 1 ELSE 0 END) AS short_trips,
        SUM(CASE WHEN trip_category = 'LONG' THEN 1 ELSE 0 END) AS long_trips,

        -- Time buckets
        SUM(CASE WHEN time_bucket = 'MORNING_RUSH' THEN 1 ELSE 0 END) AS morning_rush_rides,
        SUM(CASE WHEN time_bucket = 'EVENING_RUSH' THEN 1 ELSE 0 END) AS evening_rush_rides,
        SUM(CASE WHEN time_bucket = 'LATE_NIGHT' THEN 1 ELSE 0 END) AS late_night_rides,

        -- Weekend metrics
        SUM(CASE WHEN is_weekend THEN 1 ELSE 0 END) AS weekend_rides

    FROM ride_metrics
    GROUP BY ride_date, city
)

SELECT
    *,
    ROUND(total_tips / NULLIF(total_revenue, 0) * 100, 2) AS tip_percentage,
    ROUND(total_revenue / NULLIF(unique_drivers, 0), 2) AS revenue_per_driver,
    ROUND(total_rides::FLOAT / NULLIF(unique_drivers, 0), 2) AS rides_per_driver,
    ROUND(high_surge_rides::FLOAT / NULLIF(total_rides, 0) * 100, 2) AS surge_ride_percentage

FROM daily_rides

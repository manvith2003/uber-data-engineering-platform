{{ config(materialized='table') }}

WITH ride_metrics AS (
    SELECT * FROM {{ ref('int_ride_metrics') }}
),

driver_stats AS (
    SELECT
        driver_id,
        COUNT(*) AS total_trips,
        SUM(fare_amount) AS total_revenue,
        SUM(tip_amount) AS total_tips,
        AVG(driver_rating) AS avg_rating,
        AVG(distance_miles) AS avg_trip_distance,
        AVG(duration_minutes) AS avg_trip_duration,
        AVG(fare_per_mile) AS avg_fare_per_mile,
        AVG(speed_mph) AS avg_speed,
        STDDEV(fare_amount) AS fare_consistency,
        COUNT(DISTINCT city) AS cities_served,
        COUNT(DISTINCT vehicle_type) AS vehicle_types_driven,
        MIN(ride_timestamp) AS first_ride,
        MAX(ride_timestamp) AS last_ride,

        -- Most common city
        MODE() WITHIN GROUP (ORDER BY city) AS primary_city,

        -- Tip rate
        ROUND(SUM(tip_amount) / NULLIF(SUM(fare_amount), 0) * 100, 2) AS tip_rate,

        -- Surge utilization
        AVG(CASE WHEN is_high_surge THEN fare_amount ELSE NULL END) AS avg_surge_fare,
        SUM(CASE WHEN is_high_surge THEN 1 ELSE 0 END)::FLOAT
            / NULLIF(COUNT(*), 0) * 100 AS surge_ride_pct,

        -- Time preferences
        SUM(CASE WHEN time_bucket = 'MORNING_RUSH' THEN 1 ELSE 0 END)::FLOAT
            / NULLIF(COUNT(*), 0) * 100 AS morning_rush_pct,
        SUM(CASE WHEN time_bucket = 'LATE_NIGHT' THEN 1 ELSE 0 END)::FLOAT
            / NULLIF(COUNT(*), 0) * 100 AS late_night_pct,

        -- Weekend activity
        SUM(CASE WHEN is_weekend THEN 1 ELSE 0 END)::FLOAT
            / NULLIF(COUNT(*), 0) * 100 AS weekend_pct

    FROM ride_metrics
    GROUP BY driver_id
)

SELECT
    *,

    -- Performance score (composite)
    ROUND(
        (COALESCE(avg_rating, 0) / 5.0 * 40) +
        (LEAST(total_trips / 1000.0, 1.0) * 30) +
        (LEAST(tip_rate / 20.0, 1.0) * 15) +
        (LEAST(cities_served / 5.0, 1.0) * 15),
        2
    ) AS performance_score,

    -- Performance tier
    CASE
        WHEN (COALESCE(avg_rating, 0) / 5.0 * 40) +
             (LEAST(total_trips / 1000.0, 1.0) * 30) +
             (LEAST(tip_rate / 20.0, 1.0) * 15) +
             (LEAST(cities_served / 5.0, 1.0) * 15) >= 80 THEN 'PLATINUM'
        WHEN (COALESCE(avg_rating, 0) / 5.0 * 40) +
             (LEAST(total_trips / 1000.0, 1.0) * 30) +
             (LEAST(tip_rate / 20.0, 1.0) * 15) +
             (LEAST(cities_served / 5.0, 1.0) * 15) >= 60 THEN 'GOLD'
        WHEN (COALESCE(avg_rating, 0) / 5.0 * 40) +
             (LEAST(total_trips / 1000.0, 1.0) * 30) +
             (LEAST(tip_rate / 20.0, 1.0) * 15) +
             (LEAST(cities_served / 5.0, 1.0) * 15) >= 40 THEN 'SILVER'
        ELSE 'BRONZE'
    END AS performance_tier,

    DATEDIFF('day', first_ride, last_ride) AS active_days

FROM driver_stats

WITH rides AS (
    SELECT * FROM {{ ref('stg_rides') }}
),

ride_metrics AS (
    SELECT
        ride_id,
        ride_timestamp,
        ride_date,
        rider_id,
        driver_id,
        city,
        vehicle_type,
        payment_type,
        pickup_latitude,
        pickup_longitude,
        dropoff_latitude,
        dropoff_longitude,

        distance_miles,
        duration_minutes,
        fare_amount,
        tip_amount,
        total_charge,
        surge_multiplier,
        fare_per_mile,
        speed_mph,

        driver_rating,
        rider_rating,
        weather_condition,
        traffic_condition,
        is_weekend,
        is_rush_hour,
        event_hour,
        event_day_of_week,

        -- Derived trip classification
        CASE
            WHEN distance_miles < 2 THEN 'SHORT'
            WHEN distance_miles < 10 THEN 'MEDIUM'
            WHEN distance_miles < 25 THEN 'LONG'
            ELSE 'EXTRA_LONG'
        END AS trip_category,

        -- Fare category
        CASE
            WHEN fare_amount < 10 THEN 'LOW'
            WHEN fare_amount < 30 THEN 'MEDIUM'
            WHEN fare_amount < 75 THEN 'HIGH'
            ELSE 'PREMIUM'
        END AS fare_category,

        -- Time of day bucket
        CASE
            WHEN event_hour BETWEEN 6 AND 9 THEN 'MORNING_RUSH'
            WHEN event_hour BETWEEN 10 AND 15 THEN 'MIDDAY'
            WHEN event_hour BETWEEN 16 AND 19 THEN 'EVENING_RUSH'
            WHEN event_hour BETWEEN 20 AND 23 THEN 'EVENING'
            ELSE 'LATE_NIGHT'
        END AS time_bucket,

        -- Tip classification
        CASE
            WHEN tip_amount = 0 THEN 'NO_TIP'
            WHEN tip_amount / NULLIF(fare_amount, 0) < 0.10 THEN 'LOW_TIP'
            WHEN tip_amount / NULLIF(fare_amount, 0) < 0.20 THEN 'STANDARD_TIP'
            ELSE 'GENEROUS_TIP'
        END AS tip_category,

        -- Surge flag
        surge_multiplier > 1.5 AS is_high_surge

    FROM rides
)

SELECT * FROM ride_metrics

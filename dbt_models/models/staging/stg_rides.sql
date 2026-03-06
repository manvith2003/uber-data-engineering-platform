WITH source AS (
    SELECT * FROM {{ source('raw', 'fact_rides') }}
),

renamed AS (
    SELECT
        ride_id,
        ride_timestamp,
        ride_date,
        rider_id,
        driver_id,
        city,
        vehicle_type,
        payment_type,

        ROUND(pickup_latitude, 6)   AS pickup_latitude,
        ROUND(pickup_longitude, 6)  AS pickup_longitude,
        ROUND(dropoff_latitude, 6)  AS dropoff_latitude,
        ROUND(dropoff_longitude, 6) AS dropoff_longitude,

        COALESCE(distance_miles, 0)     AS distance_miles,
        COALESCE(duration_minutes, 0)   AS duration_minutes,
        COALESCE(fare_amount, 0)        AS fare_amount,
        COALESCE(tip_amount, 0)         AS tip_amount,
        COALESCE(total_charge, 0)       AS total_charge,
        COALESCE(surge_multiplier, 1.0) AS surge_multiplier,

        CASE
            WHEN distance_miles > 0 THEN ROUND(fare_amount / distance_miles, 2)
            ELSE 0
        END AS fare_per_mile,

        CASE
            WHEN duration_minutes > 0 THEN ROUND(distance_miles / (duration_minutes / 60), 2)
            ELSE 0
        END AS speed_mph,

        driver_rating,
        rider_rating,
        weather_condition,
        traffic_condition,
        is_weekend,
        is_rush_hour,
        event_hour,
        event_day_of_week,

        _loaded_at

    FROM source
    WHERE ride_id IS NOT NULL
      AND ride_timestamp IS NOT NULL
      AND fare_amount >= 0
      AND distance_miles >= 0
)

SELECT * FROM renamed

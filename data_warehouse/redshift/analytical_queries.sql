-- Uber Analytics - Redshift Analytical Queries
-- Complex business intelligence queries on the star schema

SET search_path TO uber_analytics;

-- ============================================================
-- 1. Revenue Trends by City (Monthly)
-- ============================================================
SELECT
    t.year,
    t.month,
    t.month_name,
    f.city,
    COUNT(f.ride_id)                          AS total_rides,
    SUM(f.fare_amount)                        AS total_revenue,
    SUM(f.tip_amount)                         AS total_tips,
    AVG(f.fare_amount)                        AS avg_fare,
    AVG(f.distance_miles)                     AS avg_distance,
    ROUND(SUM(f.tip_amount) / NULLIF(SUM(f.fare_amount), 0) * 100, 2) AS tip_percentage,
    LAG(SUM(f.fare_amount)) OVER (
        PARTITION BY f.city ORDER BY t.year, t.month
    )                                         AS prev_month_revenue,
    ROUND(
        (SUM(f.fare_amount) - LAG(SUM(f.fare_amount)) OVER (
            PARTITION BY f.city ORDER BY t.year, t.month
        )) / NULLIF(LAG(SUM(f.fare_amount)) OVER (
            PARTITION BY f.city ORDER BY t.year, t.month
        ), 0) * 100, 2
    )                                         AS revenue_growth_pct
FROM fact_rides f
JOIN dim_time t ON f.time_key = t.time_key
WHERE f.ride_status = 'COMPLETED'
GROUP BY t.year, t.month, t.month_name, f.city
ORDER BY f.city, t.year, t.month;

-- ============================================================
-- 2. Peak Hour Analysis with Surge Pricing Impact
-- ============================================================
SELECT
    EXTRACT(HOUR FROM f.ride_timestamp)       AS hour_of_day,
    f.city,
    COUNT(f.ride_id)                          AS total_rides,
    AVG(f.surge_multiplier)                   AS avg_surge,
    MAX(f.surge_multiplier)                   AS max_surge,
    AVG(f.fare_amount)                        AS avg_fare,
    AVG(f.duration_minutes)                   AS avg_duration,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.fare_amount) AS median_fare,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY f.fare_amount) AS p95_fare,
    ROUND(
        COUNT(CASE WHEN f.surge_multiplier > 1.5 THEN 1 END)::FLOAT /
        NULLIF(COUNT(*), 0) * 100, 2
    )                                         AS surge_ride_pct
FROM fact_rides f
WHERE f.ride_status = 'COMPLETED'
GROUP BY EXTRACT(HOUR FROM f.ride_timestamp), f.city
ORDER BY f.city, hour_of_day;

-- ============================================================
-- 3. Top Driver Performance Dashboard
-- ============================================================
SELECT
    d.driver_id,
    d.primary_city,
    d.performance_tier,
    d.total_trips,
    d.total_revenue,
    d.avg_rating,
    d.tip_rate,
    d.avg_trip_distance,
    d.cities_served,
    RANK() OVER (
        PARTITION BY d.primary_city
        ORDER BY d.total_revenue DESC
    )                                         AS city_revenue_rank,
    NTILE(10) OVER (ORDER BY d.total_revenue DESC) AS revenue_decile
FROM dim_drivers d
WHERE d.total_trips >= 50
ORDER BY d.total_revenue DESC
LIMIT 100;

-- ============================================================
-- 4. Weather Impact on Ride Demand & Pricing
-- ============================================================
SELECT
    f.weather_condition,
    f.city,
    COUNT(f.ride_id)                          AS total_rides,
    AVG(f.fare_amount)                        AS avg_fare,
    AVG(f.surge_multiplier)                   AS avg_surge,
    AVG(f.duration_minutes)                   AS avg_duration,
    AVG(f.distance_miles)                     AS avg_distance,
    ROUND(
        COUNT(CASE WHEN f.ride_status = 'CANCELLED' THEN 1 END)::FLOAT /
        NULLIF(COUNT(*), 0) * 100, 2
    )                                         AS cancellation_rate,
    ROUND(
        AVG(f.fare_amount) / NULLIF(
            AVG(CASE WHEN f.weather_condition = 'CLEAR' THEN f.fare_amount END)
            OVER (PARTITION BY f.city), 0
        ) * 100 - 100, 2
    )                                         AS fare_premium_vs_clear_pct
FROM fact_rides f
GROUP BY f.weather_condition, f.city
ORDER BY f.city, total_rides DESC;

-- ============================================================
-- 5. Vehicle Type Profitability Analysis
-- ============================================================
SELECT
    v.vehicle_type,
    v.category,
    COUNT(f.ride_id)                          AS total_rides,
    SUM(f.fare_amount)                        AS total_revenue,
    AVG(f.fare_per_mile)                      AS avg_fare_per_mile,
    AVG(f.speed_mph)                          AS avg_speed,
    SUM(f.tip_amount)                         AS total_tips,
    ROUND(SUM(f.fare_amount)::FLOAT / COUNT(DISTINCT f.driver_id), 2) AS revenue_per_driver,
    ROUND(SUM(f.distance_miles), 2)           AS total_miles,
    ROUND(SUM(f.fare_amount) / NULLIF(SUM(f.distance_miles), 0), 2) AS revenue_per_mile
FROM fact_rides f
JOIN dim_vehicle_types v ON f.vehicle_type = v.vehicle_type
WHERE f.ride_status = 'COMPLETED'
GROUP BY v.vehicle_type, v.category
ORDER BY total_revenue DESC;

-- ============================================================
-- 6. Rider Cohort Analysis (Weekly Retention)
-- ============================================================
WITH rider_first_week AS (
    SELECT
        rider_id,
        DATE_TRUNC('week', MIN(ride_timestamp)) AS cohort_week
    FROM fact_rides
    GROUP BY rider_id
),
rider_activity AS (
    SELECT
        f.rider_id,
        rfw.cohort_week,
        DATEDIFF('week', rfw.cohort_week, DATE_TRUNC('week', f.ride_timestamp)) AS weeks_since_first
    FROM fact_rides f
    JOIN rider_first_week rfw ON f.rider_id = rfw.rider_id
)
SELECT
    cohort_week,
    weeks_since_first,
    COUNT(DISTINCT rider_id) AS active_riders,
    FIRST_VALUE(COUNT(DISTINCT rider_id)) OVER (
        PARTITION BY cohort_week ORDER BY weeks_since_first
    ) AS cohort_size,
    ROUND(
        COUNT(DISTINCT rider_id)::FLOAT /
        FIRST_VALUE(COUNT(DISTINCT rider_id)) OVER (
            PARTITION BY cohort_week ORDER BY weeks_since_first
        ) * 100, 2
    ) AS retention_rate
FROM rider_activity
WHERE weeks_since_first <= 12
GROUP BY cohort_week, weeks_since_first
ORDER BY cohort_week, weeks_since_first;

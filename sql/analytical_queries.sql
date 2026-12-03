-- =====================================================================
-- Project | NYC Taxi Data Warehouse — Analytical Queries - Yanting Liao
-- =====================================================================
USE nyc_taxi;

-- ---------------------------------------------------------------------
-- Q1. Which pickup boroughs earn the most revenue PER TRIP,
--     and does that ranking change by time of day?
--     (revenue-per-trip = avg total_amount; sliced by dim_time.time_of_day)
-- ---------------------------------------------------------------------
SELECT
    dl.borough                         AS pickup_borough,
    dt.time_of_day,
    COUNT(*)                           AS trips,
    ROUND(AVG(f.total_amount), 2)      AS avg_revenue_per_trip,
    ROUND(AVG(f.trip_distance), 2)     AS avg_miles
FROM fact_trips f
JOIN dim_location dl ON f.pickup_location_key = dl.location_key
JOIN dim_time     dt ON f.pickup_time_key      = dt.time_key
WHERE dl.borough NOT IN ('Unknown', 'N/A')
GROUP BY dl.borough, dt.time_of_day
ORDER BY dl.borough, avg_revenue_per_trip DESC;

-- ---------------------------------------------------------------------
-- Q2. Is there a measurable relationship between weather and demand / fares?
--     Group each day by its weather_condition, compare trip volume + avg fare.
--     (trip grain -> join to daily weather via weather_key)
-- ---------------------------------------------------------------------
SELECT
    w.weather_condition,
    COUNT(*)                              AS total_trips,
    ROUND(COUNT(*) / COUNT(DISTINCT w.weather_date), 0) AS avg_trips_per_day,
    ROUND(AVG(f.fare_amount), 2)          AS avg_fare,
    ROUND(AVG(f.trip_distance), 2)        AS avg_miles,
    ROUND(AVG(f.tip_amount), 2)           AS avg_tip
FROM fact_trips f
JOIN dim_weather w ON f.weather_key = w.weather_key
WHERE w.weather_condition IS NOT NULL
GROUP BY w.weather_condition
ORDER BY avg_trips_per_day DESC;

-- ---------------------------------------------------------------------
-- Q3. How does tipping behavior vary by payment type and by borough?
--     tip_pct = tip / fare. Cash tips are usually unrecorded -> expect ~0.
-- ---------------------------------------------------------------------
SELECT
    pt.payment_desc,
    dl.borough                            AS pickup_borough,
    COUNT(*)                              AS trips,
    ROUND(AVG(f.tip_amount), 2)           AS avg_tip,
    ROUND(AVG(CASE WHEN f.fare_amount > 0
                   THEN f.tip_amount / f.fare_amount END) * 100, 1) AS avg_tip_pct
FROM fact_trips f
JOIN dim_payment_type pt ON f.payment_type_key = pt.payment_type_key
JOIN dim_location     dl ON f.pickup_location_key = dl.location_key
WHERE dl.borough NOT IN ('Unknown', 'N/A')
GROUP BY pt.payment_desc, dl.borough
ORDER BY pt.payment_desc, avg_tip_pct DESC;

-- ---------------------------------------------------------------------
-- Q4. Month-over-month trend: trip volume and average fare across the
--     five loaded months (Jan–May 2026). Uses degenerate dim source_month.
-- ---------------------------------------------------------------------
SELECT
    f.source_month,
    COUNT(*)                              AS trips,
    ROUND(AVG(f.fare_amount), 2)          AS avg_fare,
    ROUND(AVG(f.total_amount), 2)         AS avg_total,
    ROUND(AVG(f.trip_distance), 2)        AS avg_miles,
    ROUND(SUM(f.total_amount), 0)         AS total_revenue
FROM fact_trips f
GROUP BY f.source_month
ORDER BY f.source_month;

-- ---------------------------------------------------------------------
-- Q5  Borough-to-borough flow: the top 15 pickup->dropoff
--     borough pairs by trip volume. Business value: reveals the busiest
--     travel corridors MMA's client should prioritise for supply/pricing.
-- ---------------------------------------------------------------------
SELECT
    pu.borough                            AS pickup_borough,
    do.borough                            AS dropoff_borough,
    COUNT(*)                              AS trips,
    ROUND(AVG(f.total_amount), 2)         AS avg_revenue_per_trip
FROM fact_trips f
JOIN dim_location pu ON f.pickup_location_key  = pu.location_key
JOIN dim_location do ON f.dropoff_location_key = do.location_key
WHERE pu.borough NOT IN ('Unknown', 'N/A')
  AND do.borough NOT IN ('Unknown', 'N/A')
GROUP BY pu.borough, do.borough
ORDER BY trips DESC
LIMIT 15;
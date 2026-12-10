
======================================================
BUSINESS QUESTIONS
======================================================
/*

-- QUESTION 1: Which town had the most rainfall each month?

*/
WITH monthly_rainfall AS (
    SELECT
        c.name AS town,
        DATE_TRUNC('month', f.weather_date)::DATE AS month,
        SUM(f.precipitation) AS total_rainfall_mm
    FROM fact_daily_weather f
    JOIN dim_city c
        ON f.city_id = c.city_id
    GROUP BY
        c.name,
        DATE_TRUNC('month', f.weather_date)
),
ranked_rainfall AS (
    SELECT
        town,
        month,
        total_rainfall_mm,
        RANK() OVER (
            PARTITION BY month
            ORDER BY total_rainfall_mm DESC
        ) AS rainfall_rank
    FROM monthly_rainfall
)
SELECT
    month,
    town,
    ROUND(total_rainfall_mm::numeric, 1) AS total_rainfall_mm
FROM ranked_rainfall
WHERE rainfall_rank = 1
ORDER BY month;



-- --------------------------------------
QUESTION 2
-- --------------------------------------
/*
--------How many rainy days did each town experience during Long Rains and Short Rains?----
*/

SELECT
    c.name AS town,
    d.season,
    COUNT(*) AS rainy_days
FROM fact_daily_weather f
JOIN dim_city c
    ON f.city_id = c.city_id
JOIN dim_date d
    ON f.weather_date = d.date
WHERE d.season IN ('Long rains', 'Short rains')
  AND f.is_rainy_day = TRUE
GROUP BY
    c.name,
    d.season
ORDER BY
    c.name,
    d.season;





-------------------------------
QUESTION 3
-------------------------------

/*
---What were the hottest and coldest days in each town---
*/

WITH temperature_rankings AS (
    SELECT
        c.name AS town,
        f.weather_date,
        f.temp_max,
        f.temp_min,
        RANK() OVER (
            PARTITION BY c.city_id
            ORDER BY f.temp_max DESC
        ) AS hottest_rank,
        RANK() OVER (
            PARTITION BY c.city_id
            ORDER BY f.temp_min ASC
        ) AS coldest_rank
    FROM fact_daily_weather f
    JOIN dim_city c
        ON f.city_id = c.city_id
)
SELECT
    town,
    weather_date,
    'Hottest day' AS temperature_type,
    temp_max AS temperature_c
FROM temperature_rankings
WHERE hottest_rank = 1
UNION ALL
SELECT
    town,
    weather_date,
    'Coldest day' AS temperature_type,
    temp_min AS temperature_c
FROM temperature_rankings
WHERE coldest_rank = 1
ORDER BY town, temperature_type;
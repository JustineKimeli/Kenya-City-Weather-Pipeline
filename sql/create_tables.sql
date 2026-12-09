

-- =====================================================
-- Kenya City Weather Pipeline
-- Database schema
-- =====================================================

-- 1. CITY DIMENSION
CREATE TABLE IF NOT EXISTS dim_city (
    city_id INTEGER PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    county VARCHAR(100),
    latitude NUMERIC(9, 6) NOT NULL,
    longitude NUMERIC(9, 6) NOT NULL,
    elevation NUMERIC(10, 2),
    population INTEGER
);

-- 2. DATE DIMENSION
CREATE TABLE IF NOT EXISTS dim_date (
    date DATE PRIMARY KEY,
    year SMALLINT NOT NULL,
    month SMALLINT NOT NULL,
    month_name VARCHAR(20) NOT NULL,
    day_of_week VARCHAR(20) NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    season VARCHAR(20) NOT NULL
);

-- 3. WEATHER FACT TABLE
CREATE TABLE IF NOT EXISTS fact_daily_weather (
    city_id INTEGER NOT NULL,
    weather_date DATE NOT NULL,
    temp_max NUMERIC(5, 1),
    temp_min NUMERIC(5, 1),
    temp_avg NUMERIC(5, 1),
    precipitation NUMERIC(8, 1),
    rain NUMERIC(8, 1),
    wind_max NUMERIC(8, 1),
    is_rainy_day BOOLEAN NOT NULL,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (city_id, weather_date),

    CONSTRAINT fk_weather_city
        FOREIGN KEY (city_id)
        REFERENCES dim_city(city_id),

    CONSTRAINT fk_weather_date
        FOREIGN KEY (weather_date)
        REFERENCES dim_date(date)
);

-- 4. ETL WATERMARK TABLE
CREATE TABLE IF NOT EXISTS etl_watermark (
    city_id INTEGER PRIMARY KEY,
    last_date_loaded DATE,

    CONSTRAINT fk_watermark_city
        FOREIGN KEY (city_id)
        REFERENCES dim_city(city_id)
);

-- 5. REJECTED RECORDS TABLE
CREATE TABLE IF NOT EXISTS rejected_records (
    rejection_id BIGSERIAL PRIMARY KEY,
    city_name VARCHAR(100),
    weather_date DATE,
    reason TEXT NOT NULL,
    rejected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 6. ETL RUN LOG TABLE
CREATE TABLE IF NOT EXISTS etl_run_log (
    run_id BIGSERIAL PRIMARY KEY,
    start_time TIMESTAMP NOT NULL,
    end_time TIMESTAMP,
    rows_extracted INTEGER DEFAULT 0,
    rows_loaded INTEGER DEFAULT 0,
    rows_rejected INTEGER DEFAULT 0,
    status VARCHAR(20) NOT NULL,
    error_message TEXT
);

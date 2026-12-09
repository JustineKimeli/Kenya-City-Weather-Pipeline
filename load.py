
"""
Loading module for the Kenya City Weather Data Pipeline.

Responsibilities:
- Establish database connections.
- Create the weather star schema.
- Retrieve city extraction watermarks.
- Load transformed weather data.
- Store rejected records.
- Update ETL watermarks and run logs.
"""

import os
import json
from datetime import date

import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

load_dotenv()


# =====================================================
# 1. DATABASE CONNECTION
# =====================================================

def get_connection():
    """
    Establish a secure connection to the Aiven PostgreSQL database.
    """

    return psycopg2.connect(
        host=os.getenv("DB_HOST"),
        port=os.getenv("DB_PORT"),
        dbname=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        sslmode="require",
        connect_timeout=10
    )


# =====================================================
# 2. CREATE STAR SCHEMA
# =====================================================

def create_tables():
    """
    Create the three tables required for the weather star schema.

    This function will eventually be replaced by the
    sql/create_tables.sql schema script.
    """

    connection = None

    try:
        connection = get_connection()
        cursor = connection.cursor()

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dim_city (
                city_id BIGINT PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                county VARCHAR(100),
                latitude DOUBLE PRECISION NOT NULL,
                longitude DOUBLE PRECISION NOT NULL,
                elevation DOUBLE PRECISION,
                population BIGINT
            );
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dim_date (
                date DATE PRIMARY KEY,
                year SMALLINT NOT NULL,
                month SMALLINT NOT NULL,
                month_name VARCHAR(20) NOT NULL,
                day_of_week VARCHAR(20) NOT NULL,
                is_weekend BOOLEAN NOT NULL,
                season VARCHAR(20) NOT NULL
            );
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS fact_daily_weather (
                city_id BIGINT NOT NULL,
                weather_date DATE NOT NULL,

                temp_max NUMERIC(5,1),
                temp_min NUMERIC(5,1),
                temp_avg NUMERIC(5,1),

                precipitation NUMERIC(8,1),
                rain NUMERIC(8,1),
                wind_max NUMERIC(8,1),

                is_rainy_day BOOLEAN NOT NULL,

                loaded_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

                PRIMARY KEY (city_id, weather_date),

                CONSTRAINT fk_weather_city
                    FOREIGN KEY (city_id)
                    REFERENCES dim_city(city_id),

                CONSTRAINT fk_weather_date
                    FOREIGN KEY (weather_date)
                    REFERENCES dim_date(date)
            );
        """)

        connection.commit()

        print("STAR SCHEMA CREATED SUCCESSFULLY")

        cursor.close()

    except Exception:
        if connection:
            connection.rollback()
        raise

    finally:
        if connection:
            connection.close()



# =====================================================
# 3. REGISTER GEOCODED CITIES
# =====================================================

def register_cities(cities):
    """
    Insert geocoded towns into dim_city.

    Existing towns are updated rather than duplicated.
    """

    connection = None

    try:
        connection = get_connection()
        cursor = connection.cursor()

        city_values = [
            (
                city["city_id"],
                city["name"],
                city["county"],
                city["latitude"],
                city["longitude"],
                city["elevation"],
                city["population"]
            )
            for city in cities
        ]

        cursor.executemany(
            """
            INSERT INTO dim_city (
                city_id,
                name,
                county,
                latitude,
                longitude,
                elevation,
                population
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)

            ON CONFLICT (city_id)
            DO UPDATE SET
                name = EXCLUDED.name,
                county = EXCLUDED.county,
                latitude = EXCLUDED.latitude,
                longitude = EXCLUDED.longitude,
                elevation = EXCLUDED.elevation,
                population = EXCLUDED.population;
            """,
            city_values
        )

        connection.commit()

        print(f"Successfully registered {len(cities)} towns.")

        cursor.close()

    except Exception:
        if connection:
            connection.rollback()
        raise

    finally:
        if connection:
            connection.close()







# =====================================================
# 4. RETRIEVE CITY WATERMARKS
# =====================================================

def get_city_watermarks():
    """
    Retrieve registered towns and their last successful
    extraction dates.

    LEFT JOIN ensures towns without watermarks are included.
    """

    connection = None

    try:
        connection = get_connection()
        cursor = connection.cursor()

        cursor.execute("""
            SELECT
                c.city_id,
                c.name,
                c.latitude,
                c.longitude,
                w.last_date_loaded
            FROM dim_city c
            LEFT JOIN etl_watermark w
                ON c.city_id = w.city_id
            ORDER BY c.name;
        """)

        results = cursor.fetchall()

        cursor.close()

        return results

    finally:
        if connection:
            connection.close()


# =====================================================
# 4. INCREMENTAL DATA LOADING
# =====================================================

def load_incremental_data(
    valid_records,
    rejected_records,
    date_records,
    successful_windows,
    run_id,
    extracted_count,
    failed_cities
):
    """
    Load one incremental ETL batch.

    All database changes are committed together.
    If any operation fails, the transaction is rolled back.
    """

    connection = get_connection()

    try:
        cursor = connection.cursor()

        # -------------------------------------------------
        # 4.1 LOAD DATE DIMENSION
        # -------------------------------------------------

        if date_records:

            date_values = [
                (
                    record["date"],
                    record["year"],
                    record["month"],
                    record["month_name"],
                    record["day_of_week"],
                    record["is_weekend"],
                    record["season"]
                )
                for record in date_records
            ]

            execute_values(
                cursor,
                """
                INSERT INTO dim_date (
                    date,
                    year,
                    month,
                    month_name,
                    day_of_week,
                    is_weekend,
                    season
                )
                VALUES %s

                ON CONFLICT (date)
                DO UPDATE SET
                    year = EXCLUDED.year,
                    month = EXCLUDED.month,
                    month_name = EXCLUDED.month_name,
                    day_of_week = EXCLUDED.day_of_week,
                    is_weekend = EXCLUDED.is_weekend,
                    season = EXCLUDED.season;
                """,
                date_values,
                page_size=1000
            )

        print(
            f"Date dimension rows processed: {len(date_records)}"
        )

        # -------------------------------------------------
        # 4.2 LOAD WEATHER FACT TABLE
        # -------------------------------------------------

        if valid_records:

            fact_values = [
                (
                    record["city_id"],
                    date.fromisoformat(record["weather_date"]),
                    record["temp_max"],
                    record["temp_min"],
                    record["temp_avg"],
                    record["precipitation"],
                    record["rain"],
                    record["wind_max"],
                    record["is_rainy_day"]
                )
                for record in valid_records
            ]

            execute_values(
                cursor,
                """
                INSERT INTO fact_daily_weather (
                    city_id,
                    weather_date,
                    temp_max,
                    temp_min,
                    temp_avg,
                    precipitation,
                    rain,
                    wind_max,
                    is_rainy_day,
                    loaded_at
                )
                VALUES %s

                ON CONFLICT (city_id, weather_date)
                DO UPDATE SET
                    temp_max = EXCLUDED.temp_max,
                    temp_min = EXCLUDED.temp_min,
                    temp_avg = EXCLUDED.temp_avg,
                    precipitation = EXCLUDED.precipitation,
                    rain = EXCLUDED.rain,
                    wind_max = EXCLUDED.wind_max,
                    is_rainy_day = EXCLUDED.is_rainy_day,
                    loaded_at = CURRENT_TIMESTAMP;
                """,
                fact_values,
                template="""
                    (
                        %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, CURRENT_TIMESTAMP
                    )
                """,
                page_size=1000
            )

        loaded_count = len(valid_records)

        print(
            f"Weather fact rows processed: {loaded_count}"
        )

        # -------------------------------------------------
        # 4.3 STORE REJECTED RECORDS
        # -------------------------------------------------

        if rejected_records:

            rejection_values = [
                (
                    record.get("city_id"),
                    record.get("city_name"),
                    (
                        date.fromisoformat(record["weather_date"])
                        if record.get("weather_date")
                        else None
                    ),
                    json.dumps(
                        record.get("record_data", {}),
                        default=str
                    ),
                    record.get(
                        "reason",
                        "Unknown validation error"
                    )
                )
                for record in rejected_records
            ]

            execute_values(
                cursor,
                """
                INSERT INTO rejected_records (
                    city_id,
                    city_name,
                    weather_date,
                    record_data,
                    rejection_reason
                )
                VALUES %s;
                """,
                rejection_values,
                page_size=1000
            )

        print(
            f"Rejected records stored: {len(rejected_records)}"
        )

        
        # -------------------------------------------------
        # 4.4 UPDATE WATERMARKS
        # -------------------------------------------------

        watermark_values = [
            (
                city_id,
                window["last_successful_date"]
            )
            for city_id, window in successful_windows.items()
        ]

        if watermark_values:

            execute_values(
                cursor,
                """
                INSERT INTO etl_watermark (
                    city_id,
                    last_date_loaded
                )
                VALUES %s

                ON CONFLICT (city_id)
                DO UPDATE SET
                    last_date_loaded = EXCLUDED.last_date_loaded;
                """,
                watermark_values,
                template="(%s, %s)",
                page_size=1000
            )

        print(
            f"Watermarks updated: {len(watermark_values)}"
        )


        # -------------------------------------------------
        # 4.5 RECONCILIATION
        # -------------------------------------------------

        accepted_count = len(valid_records)
        rejected_count = len(rejected_records)

        if extracted_count != accepted_count + rejected_count:

            raise ValueError(
                "Data reconciliation failed: "
                f"extracted={extracted_count}, "
                f"accepted={accepted_count}, "
                f"rejected={rejected_count}"
            )

        # -------------------------------------------------
        # 4.6 UPDATE ETL RUN LOG
        # -------------------------------------------------

        status = (
            "PARTIAL_SUCCESS"
            if failed_cities
            else "SUCCESS"
        )

        error_message = (
            "Failed cities: " + ", ".join(failed_cities)
            if failed_cities
            else None
        )

        cursor.execute(
    """
    UPDATE etl_run_log
    SET
        end_time = CURRENT_TIMESTAMP,
        status = %s,
        rows_extracted = %s,
        rows_loaded = %s,
        rows_rejected = %s,
        error_message = %s
    WHERE run_id = %s;
    """,
    (
        status,
        extracted_count,
        loaded_count,
        rejected_count,
        error_message,
        run_id
    )
)

        if cursor.rowcount != 1:
            raise ValueError(
                f"ETL run log update failed for run_id {run_id}"
            )

        # -------------------------------------------------
        # 4.7 COMMIT TRANSACTION
        # -------------------------------------------------

        connection.commit()

        print("\nINCREMENTAL LOAD COMPLETED")
        print("=" * 45)
        print(f"Run ID: {run_id}")
        print(f"Status: {status}")
        print(f"Extracted: {extracted_count}")
        print(f"Accepted: {accepted_count}")
        print(f"Rejected: {rejected_count}")
        print(f"Loaded: {loaded_count}")

    except Exception:

        connection.rollback()

        print("\nLOAD FAILED - TRANSACTION ROLLED BACK")

        raise

    finally:
        connection.close()


if __name__ == "__main__":
    create_tables()
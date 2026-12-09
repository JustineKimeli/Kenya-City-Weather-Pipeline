
"""
Main orchestration module for the
Kenya City Weather Data Pipeline.
"""

import logging
from pathlib import Path
from config import TOWNS


from load import (
    get_connection,
    load_incremental_data,
    create_tables,
    register_cities
)


from extract import (
    extract_incremental_weather,
    geocode_town
)
from transform import (
    transform_weather,
    build_dim_date
)


# =====================================================
# 1. LOGGING CONFIGURATION
# =====================================================

Path("logs").mkdir(exist_ok=True)

logging.basicConfig(
    filename="logs/pipeline.log",
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    encoding="utf-8"
)


# =====================================================
# 2. CREATE ETL RUN LOG
# =====================================================

def create_run_log():

    connection = None

    try:
        connection = get_connection()
        cursor = connection.cursor()

        cursor.execute("""
            INSERT INTO etl_run_log (start_time, status)
            VALUES (NOW(),'RUNNING')
            RETURNING run_id;
        """)

        run_id = cursor.fetchone()[0]

        connection.commit()
        cursor.close()

        logging.info("ETL run %s started", run_id)

        return run_id

    except Exception:

        if connection:
            connection.rollback()

        logging.exception("Could not create ETL run log")
        raise

    finally:

        if connection:
            connection.close()


# =====================================================
# 3. RECORD FAILED ETL RUN
# =====================================================

def record_failed_run(run_id, error):

    connection = None

    try:
        connection = get_connection()
        cursor = connection.cursor()

        cursor.execute("""
            UPDATE etl_run_log
            SET
                completed_at = CURRENT_TIMESTAMP,
                status = 'FAILED',
                error_message = %s
            WHERE run_id = %s;
        """, (
            str(error)[:5000],
            run_id
        ))

        connection.commit()
        cursor.close()

    except Exception:

        if connection:
            connection.rollback()

        logging.exception(
            "Could not record failed run %s",
            run_id
        )

    finally:

        if connection:
            connection.close()


# =====================================================
# 4. MAIN PIPELINE
# =====================================================

def main():

    print("\nKENYA WEATHER DATA PIPELINE")
    print("=" * 60)

    logging.info("Starting Kenya weather data pipeline")

    run_id = create_run_log()

    try:
        # -------------------------------------------------
        # INITIALIZE DATABASE AND REGISTER CITIES
        # -------------------------------------------------

        print("\nINITIALIZING DATABASE")
        print("=" * 60)

        create_tables()

        print("\nREGISTERING KENYAN TOWNS")
        print("=" * 60)

        cities = []

        for town in TOWNS:
            print(f"Geocoding {town}...")

            city = geocode_town(town)
            cities.append(city)

        register_cities(cities)



        # -------------------------------------------------
        # STEP 1: EXTRACTION
        # -------------------------------------------------

        print("\nSTEP 1: WEATHER EXTRACTION")
        print("=" * 60)

        (
            extracted_records,
            failed_cities,
            successful_windows
        ) = extract_incremental_weather()

        extracted_count = len(extracted_records)

        print(f"\nTotal extracted records: {extracted_count}")
        print(f"Failed towns: {failed_cities}")

        logging.info(
            "Extraction completed: %s records, %s failed towns",
            extracted_count,
            len(failed_cities)
        )

        # -------------------------------------------------
        # STEP 2: TRANSFORMATION
        # -------------------------------------------------

        print("\nSTEP 2: DATA TRANSFORMATION")
        print("=" * 60)

        (
            valid_records,
            rejected_records
        ) = transform_weather(extracted_records)

        accepted_count = len(valid_records)
        rejected_count = len(rejected_records)

        print(f"Accepted records: {accepted_count}")
        print(f"Rejected records: {rejected_count}")

        logging.info(
            "Transformation completed: %s accepted, %s rejected",
            accepted_count,
            rejected_count
        )

        # -------------------------------------------------
        # STEP 3: DATE DIMENSION
        # -------------------------------------------------

        date_records = build_dim_date(extracted_records)

        print(f"Unique dates identified: {len(date_records)}")

        # -------------------------------------------------
        # STEP 4: DATA RECONCILIATION
        # -------------------------------------------------

        print("\nSTEP 3: PIPELINE RECONCILIATION")
        print("=" * 60)

        print(f"Extracted: {extracted_count}")
        print(f"Accepted:  {accepted_count}")
        print(f"Rejected:  {rejected_count}")

        if extracted_count != accepted_count + rejected_count:
            raise ValueError(
                "Data reconciliation failed: "
                "extracted records do not equal accepted + rejected"
            )

        print("Reconciliation passed.")

        logging.info(
            "Reconciliation passed: %s = %s + %s",
            extracted_count,
            accepted_count,
            rejected_count
        )

        # -------------------------------------------------
        # STEP 5: TRANSACTIONAL LOADING
        # -------------------------------------------------

        print("\nSTEP 4: DATABASE LOADING")
        print("=" * 60)

        load_incremental_data(
            valid_records=valid_records,
            rejected_records=rejected_records,
            date_records=date_records,
            successful_windows=successful_windows,
            failed_cities=failed_cities,
            run_id=run_id,
            extracted_count=extracted_count
        )

        # -------------------------------------------------
        # STEP 6: COMPLETION
        # -------------------------------------------------

        print("\nPIPELINE COMPLETED SUCCESSFULLY")
        print("=" * 60)

        print(f"Run ID: {run_id}")
        print(f"Extracted: {extracted_count}")
        print(f"Accepted: {accepted_count}")
        print(f"Rejected: {rejected_count}")
        print(f"Failed towns: {len(failed_cities)}")

        logging.info(
            "ETL run %s completed successfully",
            run_id
        )

    except Exception as error:

        logging.exception(
            "ETL pipeline failed for run %s",
            run_id
        )

        record_failed_run(run_id, error)

        print("\nPIPELINE FAILED")
        print(f"Run ID: {run_id}")
        print(f"Error: {error}")

        raise


# =====================================================
# 5. EXECUTION ENTRY POINT
# =====================================================

if __name__ == "__main__":
    main()
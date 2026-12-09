
"""
Extraction module for the Kenya City Weather Data Pipeline.

Responsibilities:
- Make reusable HTTP requests.
- Geocode Kenyan towns.
- Retrieve historical weather data.
- Calculate incremental extraction windows.
- Extract weather data using database watermarks.
"""

import requests
import time

from datetime import date, timedelta

from config import (
    GEOCODING_URL,
    WEATHER_URL,
    DAILY_VARIABLES,
    COUNTRY_CODE,
    TIMEZONE,
    REQUEST_TIMEOUT,
    RETRY_DELAYS,
    DELAY_DAYS,
    FIRST_LOAD_START_DATE
)

from load import get_city_watermarks
from transform import reshape_weather


# 1. REUSABLE HTTP REQUEST FUNCTION

def get_json(url, params):
    """
    Send an HTTP GET request and return JSON data.

    Failed requests are retried using configured delays.
    """

    for attempt in range(len(RETRY_DELAYS) + 1):

        try:
            response = requests.get(
                url,
                params=params,
                timeout=REQUEST_TIMEOUT
            )

            response.raise_for_status()

            return response.json()

        except requests.exceptions.RequestException as error:

            if attempt == len(RETRY_DELAYS):
                raise RuntimeError(
                    f"API request failed after all retries: {error}"
                ) from error

            wait_time = RETRY_DELAYS[attempt]

            print(
                f"Request failed. Retrying in {wait_time} seconds..."
            )

            time.sleep(wait_time)


# 2. GEOCODING FUNCTION

def geocode_town(town):
    """
    Retrieve geographical information for a Kenyan town.
    """

    params = {
        "name": town,
        "countryCode": COUNTRY_CODE,
        "count": 1
    }

    data = get_json(GEOCODING_URL, params)

    results = data.get("results", [])

    if not results:
        raise ValueError(
            f"No geocoding results found for {town}"
        )

    result = results[0]

    city = {
        "city_id": result.get("id"),
        "name": result.get("name"),
        "county": result.get("admin1"),
        "latitude": result.get("latitude"),
        "longitude": result.get("longitude"),
        "elevation": result.get("elevation"),
        "population": result.get("population"),
        "timezone": result.get("timezone")
    }

    return city


# 3. HISTORICAL WEATHER EXTRACTION

def fetch_weather(city, start_date, end_date):
    """
    Retrieve historical daily weather observations
    for a particular town and date range.
    """

    params = {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "start_date": start_date,
        "end_date": end_date,
        "daily": ",".join(DAILY_VARIABLES),
        "timezone": TIMEZONE
    }

    return get_json(WEATHER_URL, params)


# 4. CALCULATE INCREMENTAL EXTRACTION WINDOW

def calculate_extraction_window(
    last_successful_date,
    today=None
):
    """
    Determine which dates need to be extracted.

    First extraction:
        FIRST_LOAD_START_DATE through today - DELAY_DAYS.

    Subsequent extractions:
        Last successful date + 1 day through today - DELAY_DAYS.

    Returns:
        (start_date, end_date), or None if no new data exists.
    """

    if today is None:
        today = date.today()

    end_date = today - timedelta(days=DELAY_DAYS)

    if last_successful_date is None:

        start_date = date.fromisoformat(
            FIRST_LOAD_START_DATE
        )

    else:

        if isinstance(last_successful_date, str):
            last_successful_date = date.fromisoformat(
                last_successful_date
            )

        start_date = last_successful_date + timedelta(days=1)

    if start_date > end_date:
        return None

    return start_date, end_date


# 5. INCREMENTAL WEATHER EXTRACTION

def extract_incremental_weather():
    """
    Extract new weather records for all registered towns.

    Uses database watermarks to avoid downloading
    previously processed dates.

    Returns:
        all_records:
            Extracted and reshaped weather records.

        failed_cities:
            Towns whose extraction failed.

        successful_windows:
            Successfully extracted date ranges by city_id.
    """

    city_watermarks = get_city_watermarks()

    all_records = []
    failed_cities = []
    successful_windows = {}

    print("\nINCREMENTAL WEATHER EXTRACTION")
    print("=" * 65)

    for row in city_watermarks:

        (
            city_id,
            name,
            latitude,
            longitude,
            last_successful_date
        ) = row

        city = {
            "city_id": city_id,
            "name": name,
            "latitude": latitude,
            "longitude": longitude
        }

        try:

            extraction_window = calculate_extraction_window(
                last_successful_date
            )

            if extraction_window is None:

                print(
                    f"\n{name}: No new data available"
                )

                continue

            start_date, end_date = extraction_window

            print(f"\nExtracting: {name}")
            print(
                f"Date range: {start_date} to {end_date}"
            )

            weather_data = fetch_weather(
                city,
                start_date.isoformat(),
                end_date.isoformat()
            )

            records = reshape_weather(
                city,
                weather_data
            )

            all_records.extend(records)

            successful_windows[city_id] = {
                "city_name": name,
                "start_date": start_date,
                "last_successful_date": end_date
            }

            print(
                f"Records extracted: {len(records)}"
            )

        except Exception as error:

            failed_cities.append(name)

            print(
                f"\nExtraction failed for {name}: {error}"
            )

    print("\nEXTRACTION SUMMARY")
    print("=" * 65)

    print(
        f"Total records extracted: {len(all_records)}"
    )

    print(
        f"Failed towns: {failed_cities}"
    )

    return (
        all_records,
        failed_cities,
        successful_windows
    )


if __name__ == "__main__":

    records, failed, windows = extract_incremental_weather()

    print("\nEXTRACTION TEST COMPLETED")
    print(f"Records: {len(records)}")
    print(f"Failed towns: {failed}")

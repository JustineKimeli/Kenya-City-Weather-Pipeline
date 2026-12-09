
"""
Transformation and data-quality module for the
Kenya City Weather Data Pipeline.
"""

from datetime import datetime
import math


# =====================================================
# 1. RESHAPE RAW WEATHER DATA
# =====================================================

def reshape_weather(city, weather_data):
    """
    Convert the Open-Meteo daily response into
    one record per town per date.
    """

    daily = weather_data["daily"]

    records = []

    weather_rows = zip(
        daily["time"],
        daily["temperature_2m_max"],
        daily["temperature_2m_min"],
        daily["precipitation_sum"],
        daily["rain_sum"],
        daily["wind_speed_10m_max"]
    )

    for (
        weather_date,
        temp_max,
        temp_min,
        precipitation,
        rain,
        wind_max
    ) in weather_rows:

        records.append({
            "city_id": city["city_id"],
            "city_name": city["name"],
            "weather_date": weather_date,
            "temp_max": temp_max,
            "temp_min": temp_min,
            "precipitation": precipitation,
            "rain": rain,
            "wind_max": wind_max
        })

    return records


# 2. VALIDATE WEATHER RECORDS

def validate_records(records):
    """
    Separate valid weather records from rejected records.

    Validation rules:
    - No duplicate town/date combinations.
    - Required fields must be present.
    - Numeric fields must contain finite numbers.
    - Maximum temperature must not be below minimum.
    - Temperatures must be between -5 and 50 Celsius.
    - Precipitation and rain must not be negative.
    """

    valid_records = []
    rejected_records = []
    seen_records = set()

    required_fields = [
        "city_id",
        "city_name",
        "weather_date",
        "temp_max",
        "temp_min",
        "precipitation",
        "rain",
        "wind_max"
    ]

    numeric_fields = [
        "temp_max",
        "temp_min",
        "precipitation",
        "rain",
        "wind_max"
    ]

    for record in records:

        reason = None

        record_key = (
            record.get("city_id"),
            record.get("weather_date")
        )

        # Rule 1: Duplicate town and date
        if record_key in seen_records:
            reason = "Duplicate town and date"
        else:
            seen_records.add(record_key)

        # Rule 2: Required values
        if reason is None:
            for field in required_fields:
                if record.get(field) is None:
                    reason = f"Missing required value: {field}"
                    break

        # Rule 3: Numeric values must be finite
        if reason is None:
            for field in numeric_fields:

                value = record[field]

                if (
                    isinstance(value, bool)
                    or not isinstance(value, (int, float))
                    or not math.isfinite(value)
                ):
                    reason = f"Invalid numeric value: {field}"
                    break

        # Rule 4: Maximum temperature must not be
        # below minimum temperature
        if reason is None:
            if record["temp_max"] < record["temp_min"]:
                reason = "Maximum temperature below minimum"

        # Rule 5: Temperature range
        if reason is None:
            for field in ["temp_max", "temp_min"]:

                if not -5 <= record[field] <= 50:
                    reason = f"{field} outside -5 to 50 Celsius"
                    break

        # Rule 6: Negative precipitation or rain
        if reason is None:
            if record["precipitation"] < 0:
                reason = "Negative precipitation"

        if reason is None:
            if record["rain"] < 0:
                reason = "Negative rain"

        # Rule 7: Valid date format
        if reason is None:
            try:
                datetime.strptime(
                    record["weather_date"],
                    "%Y-%m-%d"
                )
            except (ValueError, TypeError):
                reason = "Invalid weather date"

        # Accept or reject
        if reason:

            rejected_records.append({
                "city_id": record.get("city_id"),
                "city_name": record.get("city_name"),
                "weather_date": record.get("weather_date"),
                "record_data": record.copy(),
                "reason": reason,
                "rejected_at": datetime.now()
            })

        else:
            valid_records.append(record)

    return valid_records, rejected_records


# 3. DERIVE WEATHER FIELDS

def derive_weather_fields(records):
    """
    Calculate average temperature and rainy-day indicator.
    Round numerical weather measurements to one decimal.
    """

    transformed_records = []

    for record in records:

        temp_avg = (
            record["temp_max"] + record["temp_min"]
        ) / 2

        is_rainy_day = record["precipitation"] >= 1.0

        transformed_record = record.copy()

        transformed_record["temp_max"] = round(
            record["temp_max"], 1
        )

        transformed_record["temp_min"] = round(
            record["temp_min"], 1
        )

        transformed_record["temp_avg"] = round(
            temp_avg, 1
        )

        transformed_record["precipitation"] = round(
            record["precipitation"], 1
        )

        transformed_record["rain"] = round(
            record["rain"], 1
        )

        transformed_record["wind_max"] = round(
            record["wind_max"], 1
        )

        transformed_record["is_rainy_day"] = is_rainy_day

        transformed_records.append(transformed_record)

    return transformed_records



# 4. TRANSFORMATION PIPELINE

def transform_weather(records):
    """
    Validate raw records, derive additional fields,
    and return accepted and rejected records.
    """

    valid_records, rejected_records = validate_records(records)

    transformed_records = derive_weather_fields(valid_records)

    return transformed_records, rejected_records


# 5. KENYAN SEASON CLASSIFICATION

def get_season(month):

    if month in [3, 4, 5]:
        return "Long rains"

    elif month in [10, 11, 12]:
        return "Short rains"

    else:
        return "Dry season"


# 
# 6. BUILD DATE DIMENSION

def build_dim_date(records):
    """
    Create unique calendar records from extracted
    weather dates.
    """

    date_dimension = {}

    for record in records:

        date_value = datetime.strptime(
            record["weather_date"],
            "%Y-%m-%d"
        ).date()

        month = date_value.month

        date_record = {
            "date": date_value,
            "year": date_value.year,
            "month": month,
            "month_name": date_value.strftime("%B"),
            "day_of_week": date_value.strftime("%A"),
            "is_weekend": date_value.weekday() >= 5,
            "season": get_season(month)
        }

        date_dimension[date_value] = date_record

    return list(date_dimension.values())



# 7. BASIC MODULE TESTS

if __name__ == "__main__":

    print("\nTRANSFORMATION MODULE TEST")
    print("=" * 50)

    test_records = [
        {
            "city_id": 184745,
            "city_name": "Nairobi",
            "weather_date": "2026-11-01",
            "temp_max": 25.0,
            "temp_min": 17.0,
            "precipitation": 2.0,
            "rain": 2.0,
            "wind_max": 10.0
        },
        {
            "city_id": 184745,
            "city_name": "Nairobi",
            "weather_date": "2026-11-02",
            "temp_max": 63.0,
            "temp_min": 18.0,
            "precipitation": 0.0,
            "rain": 0.0,
            "wind_max": 10.0
        },
        {
            "city_id": 184745,
            "city_name": "Nairobi",
            "weather_date": "2026-11-03",
            "temp_max": 25.0,
            "temp_min": 17.0,
            "precipitation": -2.0,
            "rain": 0.0,
            "wind_max": 10.0
        }
    ]

    transformed, rejected = transform_weather(test_records)

    print(f"Input records: {len(test_records)}")
    print(f"Accepted records: {len(transformed)}")
    print(f"Rejected records: {len(rejected)}")

    print("\nREJECTION REASONS")

    for record in rejected:
        print(record["reason"])

    print("\nTRANSFORMED RECORD")

    if transformed:
        print(transformed[0])

    print("\nDATE DIMENSION")

    date_records = build_dim_date(test_records)

    for record in date_records:
        print(record)

    print("\nSEASON CLASSIFICATION")

    for month in [1, 3, 5, 6, 9, 10, 12]:
        print(f"Month {month}: {get_season(month)}")

    print("\nTRANSFORMATION TEST COMPLETED")
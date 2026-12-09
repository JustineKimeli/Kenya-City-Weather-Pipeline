
# config.py


# API CONFIGURATION

GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"

WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"


# TOWNS

TOWNS = [
    "Nairobi",
    "Mombasa",
    "Kisumu",
    "Nakuru",
    "Eldoret"
]



# WEATHER VARIABLES

DAILY_VARIABLES = [
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "rain_sum",
    "wind_speed_10m_max"
]


# EXTRACTION SETTINGS


COUNTRY_CODE = "KE"

TIMEZONE = "Africa/Nairobi"

REQUEST_TIMEOUT = 30

RETRY_DELAYS = [1, 2, 4]

DELAY_DAYS = 5

FIRST_LOAD_START_DATE = "2025-01-01"



# WEEK 1 TEST PERIOD

TEST_START_DATE = "2026-10-01"

TEST_END_DATE = "2026-10-31"
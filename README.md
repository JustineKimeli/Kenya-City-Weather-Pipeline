# Kenya City Weather Data Pipeline
An incremental ETL pipeline for collecting, transforming, validating and analysing historical weather data for five Kenyan towns using Python and PostgreSQL.

## 1. Overview

This project involved building a Python ETL pipeline to collect, transform, validate, and store historical weather data for five major towns: Nairobi, Mombasa, Kisumu, Nakuru, and Eldoret.
The pipeline uses weather data from Open-Meteo and stores the processed records in a PostgreSQL database. It was designed to support both the initial historical data load and subsequent incremental updates.
The main goal was to practise building a complete data pipeline, from API extraction to database loading and SQL-based analysis.

## 2. Approach

The project follows three main ETL stages:

**Extraction**
- Used the Open-Meteo Geocoding API to retrieve the locations of the five towns.
- Retrieved daily historical weather data from the Open-Meteo Historical Weather API.
- Implemented request timeouts and retry handling for API requests.
- Used watermarks to determine which dates needed to be extracted during incremental runs.
- Applied a five-day delay to avoid loading recent, potentially incomplete weather data.

**Transformation and validation**
- Converted the API response into a structured tabular format.
- Calculated average temperature and identified rainy days.
- Added date attributes, including month, year, and rainfall season.
- Checked records for missing values, invalid temperatures, negative precipitation, and duplicate town/date combinations.
- Separated invalid records for tracking.

**Loading**
- Stored the data in PostgreSQL using a star schema.
- Used `dim_city` and `dim_date` as dimension tables and `fact_daily_weather` as the fact table.
- Used database upserts to support repeatable loads.
- Maintained ETL watermarks and run logs to track pipeline execution.

## 3. Project Structure

```text
kenya_weather_pipeline/
├── .env
├── .gitignore
├── requirements.txt
├── config.py
├── extract.py
├── transform.py
├── load.py
├── pipeline.py
├── sql/
│   ├── create_tables.sql
│   └── business_questions.sql
├── logs/
└── README.md
```

The Python modules separate configuration, extraction, transformation, loading, and pipeline orchestration. The SQL folder contains the database creation scripts and business analysis queries. Database credentials are stored in `.env` rather than hard-coded in the source files.

## 4. Results

The initial successful pipeline run extracted weather data for all five towns, covering **1 January 2025 to 4 December 2026**.

| Metric | Result |
|---|---:|
| Towns processed | 5 |
| Unique dates | 703 |
| Records extracted | 3,515 |
| Records accepted | 3,515 |
| Records rejected | 0 |
| Weather records loaded | 3,515 |
| Watermarks updated | 5 |
| Pipeline status | SUCCESS |

The loaded data was also used to answer three business questions through SQL:

1. Which town recorded the highest rainfall in each month?
2. How many rainy days did each town experience during the long and short rainy seasons?
3. What were the hottest and coldest recorded days for each town?

These queries demonstrated how the weather data could be used for reporting and analysis.

## 5. Data Source

Weather data was obtained from the following Open-Meteo APIs:

- [Open-Meteo Geocoding API](https://open-meteo.com/en/docs/geocoding-api) – used to retrieve town coordinates.
- [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) – used to retrieve historical daily weather observations.

## 6. Conclusion

This project provided practical experience in building an end-to-end ETL pipeline using Python and PostgreSQL. It covered API integration, data transformation, validation, relational database design, incremental loading, logging, and SQL analysis.

The initial load completed successfully, with all 3,515 extracted records accepted and loaded. Further testing of incremental loading, duplicate prevention, failure handling, and the seven-day Mombasa reload is still important to verify the remaining project requirements.
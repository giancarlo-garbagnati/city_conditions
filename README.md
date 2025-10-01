# City Conditions (Airflow → Snowflake)

A tiny, low-cost pipeline that ingests **current weather** and **air quality (PM2.5/PM10)** for a few cities, stores raw JSON in Snowflake, and builds a tidy table + “latest conditions” view. Runs on a local Airflow (Docker) scheduler.

## Architecture

- **Airflow** (Docker) orchestrates:
  1. `extract_weather` → Open-Meteo Forecast (`current` block)
  2. `extract_air` → Open-Meteo Air Quality (`current` block)
  3. `load_raw` → insert JSON payloads into Snowflake RAW
  4. `transform_and_load_curated` → build `ANALYTICS.CONDITIONS`
  5. `create_or_refresh_views` → keep `VW_LATEST_CONDITIONS` fresh

- **Snowflake** stores:
  - `CITY_CONDITIONS.RAW.WEATHER_JSON`
  - `CITY_CONDITIONS.RAW.AIR_JSON`
  - `CITY_CONDITIONS.ANALYTICS.CONDITIONS`
  - `CITY_CONDITIONS.ANALYTICS.VW_LATEST_CONDITIONS`

## Data sources (free, no API key)

- **Weather:** https://api.open-meteo.com (forecast `current`)
- **Air quality:** https://air-quality-api.open-meteo.com (current `pm2_5`, `pm10`)

## Repo Layout

```
city-conditions/
├─ docker-compose.yml
├─ .env                        # NEVER COMMIT
├─ .gitignore
└─ airflow/
   ├─ dags/
   │  └─ city_conditions_dag.py
   ├─ include/
   │  └─ cities.yml            # edit your city list here
   ├─ logs/
   └─ plugins/
```

## Prerequisites

- Docker Desktop (with `docker compose`)
- A Snowflake account and user credentials
- (Optional) Git

## 1) Snowflake Bootstrap (run once in a Worksheet)

```sql
USE ROLE ACCOUNTADMIN;

CREATE WAREHOUSE IF NOT EXISTS WH_TINY
  WITH WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME  = TRUE
  INITIALLY_SUSPENDED = TRUE;

CREATE OR REPLACE DATABASE CITY_CONDITIONS;
CREATE SCHEMA IF NOT EXISTS CITY_CONDITIONS.RAW;
CREATE SCHEMA IF NOT EXISTS CITY_CONDITIONS.ANALYTICS;

CREATE OR REPLACE TABLE CITY_CONDITIONS.RAW.WEATHER_JSON (
  CITY STRING, LAT FLOAT, LON FLOAT, COLLECTED_AT TIMESTAMP_TZ, PAYLOAD VARIANT
);
CREATE OR REPLACE TABLE CITY_CONDITIONS.RAW.AIR_JSON (
  CITY STRING, COUNTRY STRING, COLLECTED_AT TIMESTAMP_TZ, PAYLOAD VARIANT
);
CREATE OR REPLACE TABLE CITY_CONDITIONS.ANALYTICS.CONDITIONS (
  CITY STRING, OBSERVED_AT TIMESTAMP_TZ,
  TEMP_C FLOAT, HUMIDITY_PCT FLOAT, WIND_KPH FLOAT, PM25 FLOAT, PM10 FLOAT,
  SOURCE_WEATHER STRING, SOURCE_AIR STRING
);

CREATE OR REPLACE VIEW CITY_CONDITIONS.ANALYTICS.VW_LATEST_CONDITIONS AS
SELECT t.*
FROM CITY_CONDITIONS.ANALYTICS.CONDITIONS t
QUALIFY ROW_NUMBER() OVER (PARTITION BY CITY ORDER BY OBSERVED_AT DESC) = 1;
```

(Optionally set a default warehouse for your user:)
```sql
ALTER USER <YOUR_USER> SET DEFAULT_WAREHOUSE = WH_TINY;
```

## 2) Configure cities

`airflow/include/cities.yml`
```yaml
cities:
  - { name: "San Francisco", lat: 37.7749, lon: -122.4194,  country: "US" }
  - { name: "Seattle",       lat: 47.6062, lon: -122.3321,  country: "US" }
  - { name: "San Diego",     lat: 32.7157, lon: -117.1611,  country: "US" }
  - { name: "San Leandro",   lat: 37.7249, lon: -122.1561,  country: "US" }
```

## 3) Secrets & environment

Create `.env` in the project root (same folder as `docker-compose.yml`). **Do not commit.**

```env
SNOWFLAKE_ACCOUNT=abc12345.us-west-2   # no https://, no domain suffix
SNOWFLAKE_USER=YOUR_USER
SNOWFLAKE_PASSWORD=YOUR_PASSWORD
SNOWFLAKE_ROLE=ACCOUNTADMIN            # or a role with needed privs
SNOWFLAKE_WAREHOUSE=WH_TINY
SNOWFLAKE_DATABASE=CITY_CONDITIONS
SNOWFLAKE_SCHEMA_RAW=RAW
SNOWFLAKE_SCHEMA_ANALYTICS=ANALYTICS
```

Add a `.gitignore`:
```gitignore
.env
*.env
__pycache__/
*.pyc
airflow/logs/
.DS_Store
Thumbs.db
```

## 4) Docker Compose

`docker-compose.yml`
```yaml
services:
  airflow:
    image: apache/airflow:2.9.3-python3.11
    environment:
      - AIRFLOW__CORE__LOAD_EXAMPLES=False
      - AIRFLOW__CORE__DEFAULT_TIMEZONE=America/Los_Angeles
      - _PIP_ADDITIONAL_REQUIREMENTS=snowflake-connector-python==3.10.1 requests==2.32.3 pyyaml==6.0.2 certifi==2024.7.4
      - SNOWFLAKE_ACCOUNT=${SNOWFLAKE_ACCOUNT}
      - SNOWFLAKE_USER=${SNOWFLAKE_USER}
      - SNOWFLAKE_PASSWORD=${SNOWFLAKE_PASSWORD}
      - SNOWFLAKE_ROLE=${SNOWFLAKE_ROLE}
      - SNOWFLAKE_WAREHOUSE=${SNOWFLAKE_WAREHOUSE}
      - SNOWFLAKE_DATABASE=${SNOWFLAKE_DATABASE}
      - SNOWFLAKE_SCHEMA_RAW=${SNOWFLAKE_SCHEMA_RAW}
      - SNOWFLAKE_SCHEMA_ANALYTICS=${SNOWFLAKE_SCHEMA_ANALYTICS}
    volumes:
      - ./airflow/dags:/opt/airflow/dags
      - ./airflow/include:/opt/airflow/include
      - ./airflow/logs:/opt/airflow/logs
      - ./airflow/plugins:/opt/airflow/plugins
    command: >
      bash -lc "
        airflow db init &&
        airflow users create --username admin --password admin --firstname a --lastname a --role Admin --email a@a.com || true &&
        airflow webserver & airflow scheduler
      "
    ports:
      - "8080:8080"
```

## 5) Start Airflow

From the project root:
```bash
docker compose up -d
docker compose ps
docker compose config   # sanity: .env expanded
```

Open the UI: http://localhost:8080 (user/pass: `admin` / `admin`)

Turn on the DAG **`city_conditions`** and **Trigger** a run.

## 6) Verify in Snowflake

```sql
-- raw tables populated?
SELECT CITY, COUNT(*) AS n, MAX(COLLECTED_AT) AS latest
FROM CITY_CONDITIONS.RAW.WEATHER_JSON
GROUP BY CITY
ORDER BY CITY;

SELECT CITY, OBSERVED_AT, TEMP_C, HUMIDITY_PCT, WIND_KPH, PM25, PM10
FROM CITY_CONDITIONS.ANALYTICS.VW_LATEST_CONDITIONS
ORDER BY CITY;
```

## 7) Scheduling / Cost

- Default schedule: every 3 hours (`0 */3 * * *`)
- Warehouse: `XSMALL`, `AUTO_SUSPEND=60`, `AUTO_RESUME=TRUE`
- Start with 3–5 cities and keep raw retention to ~30–60 days.

## 8) Common troubleshooting

- **410 Gone from OpenAQ**: we use **Open-Meteo Air Quality** instead.
- **Can’t open UI**: port in use → change to `8081:8080`, `docker compose down && up -d`.
- **No active warehouse selected**: run `USE WAREHOUSE WH_TINY;` in the transform/load tasks or set a default warehouse on the user.
- **Object does not exist**: ensure fully qualified names `DB.SCHEMA.TABLE` and that your `.env` points to the correct account/role.
- **VARIANT → FLOAT cast errors**: cast via `::string` and `TRY_TO_NUMBER(...)`.

## 9) Extending

- Add Slack/email alerts if `PM2.5 > 100`
- Daily aggregates table (avg, max per day/city)
- Swap to staging + `COPY INTO` for batch loads
- Add dbt for tests/docs and clearer models
 

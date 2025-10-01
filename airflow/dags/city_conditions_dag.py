from datetime import datetime, timedelta
import json, requests, os, pathlib, yaml
from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
import snowflake.connector as sf

# env variables
""" env variables
Set up .env in project root next to docker-compose.yml then run:
$ docker compose down
$ docker compose up -d
$ docker compose up airflow
$ docker compose up -d
To first clear all containers then create a new one
$ docker compose ps
To check if it's up, then try http://localhost:8080/
$ docker compose restart airflow
To refresh code
$ docker compose ps
$ docker compose logs -f airflow
For sanity checks
"""
DB      = os.getenv("SNOWFLAKE_DATABASE", "CITY_CONDITIONS")
SC_RAW  = os.getenv("SNOWFLAKE_SCHEMA_RAW", "RAW")
SC_AN   = os.getenv("SNOWFLAKE_SCHEMA_ANALYTICS", "ANALYTICS")
WARE    = os.getenv("SNOWFLAKE_WAREHOUSE", "WH_TINY")
ROLE    = os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN")
ACCT    = os.getenv("SNOWFLAKE_ACCOUNT")
USER    = os.getenv("SNOWFLAKE_USER")
PWD     = os.getenv("SNOWFLAKE_PASSWORD")

BASE = pathlib.Path("/opt/airflow/include")
CITIES = yaml.safe_load((BASE / "cities.yml").read_text())["cities"]

def sf_conn():
    return sf.connect(
        account=ACCT, user=USER, password=PWD,
        warehouse=WARE, role=ROLE, database=DB
    )

default_args = {
    "owner": "data",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="city_conditions",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="0 */3 * * *",   # every 3 hours (cheap)
    catchup=False,
    tags=["weather","air"],
) as dag:

    @task()
    def extract_weather():
        results = []
        for c in CITIES:
            # Open-Meteo: metric units, hourly current-ish data
            url = (
              "https://api.open-meteo.com/v1/forecast"
              f"?latitude={c['lat']}&longitude={c['lon']}"
              "&current=temperature_2m,relative_humidity_2m,wind_speed_10m"
              "&timezone=UTC"
            )
            r = requests.get(url, timeout=30)
            r.raise_for_status()
            payload = r.json()
            results.append({
                "city": c["name"],
                "lat": c["lat"],
                "lon": c["lon"],
                "collected_at": datetime.utcnow().isoformat(),
                "payload": payload,
                "source": "open-meteo"
            })
        return results

    @task()
    def extract_air():
        """
        Use Open-Meteo Air Quality API (no key). Grabs current PM2.5/PM10 by lat/lon.
        Returns a list of dicts for load_raw.
        """
        import requests
        from datetime import datetime, timezone

        out = []
        for c in CITIES:
            lat, lon = c["lat"], c["lon"]
            city, country = c["name"], c["country"]
            collected_at = datetime.now(timezone.utc).isoformat()

            try:
                r = requests.get(
                    "https://air-quality-api.open-meteo.com/v1/air-quality",
                    params={
                        "latitude": lat,
                        "longitude": lon,
                        "current": "pm10,pm2_5",
                        "timezone": "UTC",
                    },
                    timeout=30,
                )
                r.raise_for_status()
                payload = r.json()
                source = "open-meteo-current"
            except Exception as e:
                # keep pipeline alive; downstream will see NULLs
                payload = {"error": str(e)}
                source = "open-meteo-error"

            out.append(
                {
                    "city": city,
                    "country": country,
                    "collected_at": collected_at,
                    "payload": payload,
                    "source": source,
                }
            )
        return out

    @task()
    def load_raw(weather_json, air_json):
        """
        Insert raw payloads into CITY_CONDITIONS.RAW.WEATHER_JSON and AIR_JSON.
        Relies on CURRENT_TIMESTAMP() for COLLECTED_AT.
        """
        import json

        conn = sf_conn()
        cur = conn.cursor()
        try:
            # ---- Make sure compute is active (and show diagnostics if not) ----
            try:
                cur.execute(f"USE WAREHOUSE {WARE}")  # e.g., WH_TINY
            except Exception as e:
                cur.execute("SHOW WAREHOUSES")
                print("Available warehouses:", [r[1] for r in cur.fetchall()])
                cur.execute("SELECT CURRENT_ACCOUNT(), CURRENT_ROLE()")
                print("Session account/role:", cur.fetchone())
                raise

            # ---- Set DB/schema (not strictly required if using fully-qualified names, but helpful) ----
            cur.execute(f"USE DATABASE {DB}")              # e.g., CITY_CONDITIONS
            cur.execute(f"USE SCHEMA {DB}.{SC_RAW}")       # e.g., CITY_CONDITIONS.RAW

            # ---- Print session context for quick debugging ----
            cur.execute("SELECT CURRENT_ACCOUNT(), CURRENT_ROLE(), CURRENT_WAREHOUSE(), CURRENT_DATABASE(), CURRENT_SCHEMA()")
            print("SNOWFLAKE SESSION:", cur.fetchone())

            # -----------------------
            # Insert WEATHER payloads
            # -----------------------
            weather_sql = f"""
                INSERT INTO {DB}.{SC_RAW}.WEATHER_JSON (CITY, LAT, LON, COLLECTED_AT, PAYLOAD)
                SELECT %s, %s, %s, CURRENT_TIMESTAMP(), PARSE_JSON(%s)
            """
            for rec in weather_json:
                cur.execute(
                    weather_sql,
                    (
                        rec["city"],
                        rec["lat"],
                        rec["lon"],
                        json.dumps(rec["payload"]),
                    ),
                )

            # -------------------
            # Insert AIR payloads
            # -------------------
            air_sql = f"""
                INSERT INTO {DB}.{SC_RAW}.AIR_JSON (CITY, COUNTRY, COLLECTED_AT, PAYLOAD)
                SELECT %s, %s, CURRENT_TIMESTAMP(), PARSE_JSON(%s)
            """
            for rec in air_json:
                cur.execute(
                    air_sql,
                    (
                        rec["city"],
                        rec["country"],
                        json.dumps(rec["payload"]),
                    ),
                )

            print(f"Inserted {len(weather_json)} weather rows and {len(air_json)} air rows into {DB}.{SC_RAW}.")
        finally:
            cur.close()
            conn.close()


    @task()
    def transform_and_load_curated():
        """
        Build ANALYTICS.CONDITIONS from the most recent RAW payloads.
        Uses explicit ::string casts out of VARIANT to avoid VARIANT→FLOAT try_cast errors.
        """
        conn = sf_conn()
        cur = conn.cursor()
        try:
            # Use fully-qualified names and set context
            cur.execute(f"USE WAREHOUSE {WARE}")
            cur.execute(f"USE DATABASE {DB}")
            cur.execute(f"USE SCHEMA {DB}.{SC_AN}")

            cur.execute(f"""
            INSERT INTO {DB}.{SC_AN}.CONDITIONS
            (CITY, OBSERVED_AT, TEMP_C, HUMIDITY_PCT, WIND_KPH, PM25, PM10, SOURCE_WEATHER, SOURCE_AIR)
            WITH
            -- Weather (Open-Meteo /forecast?current=...)
            W AS (
            SELECT
                CITY,
                TRY_TO_TIMESTAMP_TZ( (PAYLOAD:current:time)::string )                         AS OBSERVED_AT,
                TRY_TO_NUMBER(       (PAYLOAD:current:temperature_2m)::string )               AS TEMP_C,
                TRY_TO_NUMBER(       (PAYLOAD:current:relative_humidity_2m)::string )         AS HUMIDITY_PCT,
                -- wind_speed_10m is m/s; convert to km/h
                TRY_TO_NUMBER(       (PAYLOAD:current:wind_speed_10m)::string ) * 3.6         AS WIND_KPH
            FROM {DB}.{SC_RAW}.WEATHER_JSON
            QUALIFY ROW_NUMBER() OVER (PARTITION BY CITY ORDER BY COLLECTED_AT DESC) = 1
            ),

            -- Air Quality (Open-Meteo air-quality /v1/air-quality?current=pm2_5,pm10)
            A AS (
            SELECT
                CITY,
                TRY_TO_NUMBER( (PAYLOAD:current:pm2_5)::string ) AS PM25,
                TRY_TO_NUMBER( (PAYLOAD:current:pm10)::string  ) AS PM10
            FROM {DB}.{SC_RAW}.AIR_JSON
            QUALIFY ROW_NUMBER() OVER (PARTITION BY CITY ORDER BY COLLECTED_AT DESC) = 1
            )

            SELECT
            W.CITY,
            W.OBSERVED_AT,
            W.TEMP_C,
            W.HUMIDITY_PCT,
            W.WIND_KPH,
            A.PM25,
            A.PM10,
            'open-meteo'       AS SOURCE_WEATHER,
            'open-meteo-air'   AS SOURCE_AIR
            FROM W
            LEFT JOIN A USING (CITY);
            """)
        finally:
            cur.close()
            conn.close()

    @task()
    def create_or_refresh_views():
        conn = sf_conn(); cur = conn.cursor()
        try:
            cur.execute(f"USE SCHEMA {DB}.{SC_AN}")
            cur.execute("""
            CREATE OR REPLACE VIEW VW_LATEST_CONDITIONS AS
            SELECT t.*
            FROM CONDITIONS t
            QUALIFY ROW_NUMBER() OVER (PARTITION BY CITY ORDER BY OBSERVED_AT DESC) = 1;
            """)
        finally:
            cur.close(); conn.close()

    w = extract_weather()
    a = extract_air()
    r = load_raw(w, a)
    c = transform_and_load_curated()
    v = create_or_refresh_views()
    r >> c >> v
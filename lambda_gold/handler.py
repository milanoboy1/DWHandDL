"""
Gold Layer Loader — AWS Lambda Handler
========================================
Reads clean JSON Lines from the silver S3 bucket and upserts records
into Aurora Serverless v2 (PostgreSQL) via the RDS Data API.

Triggered by S3 PUT events on the silver bucket.

Silver S3 key pattern:
    silver/{source}/city={city}/date={YYYY-MM-DD}/{source}_{timestamp}.json

Tables written:
    fact_flights         — one row per flight (upsert on flight_iata + departure_time)
    fact_weather_hourly  — one row per location/hour (upsert on city + observation_time)
    fact_weather_daily   — one row per location/day  (upsert on city + forecast_date)

Environment variables:
    AURORA_CLUSTER_ARN  — ARN of the Aurora Serverless v2 cluster
    AURORA_SECRET_ARN   — ARN of the Secrets Manager secret (DB credentials)
    AURORA_DATABASE     — database name (default: aeroinsights)
"""

import json
import logging
import os
from urllib.parse import unquote_plus

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3  = boto3.client("s3")
rds = boto3.client("rds-data")

CLUSTER_ARN = os.environ["AURORA_CLUSTER_ARN"]
SECRET_ARN  = os.environ["AURORA_SECRET_ARN"]
DATABASE    = os.environ.get("AURORA_DATABASE", "aeroinsights")


# ---------------------------------------------------------------------------
# RDS Data API helpers
# ---------------------------------------------------------------------------

def _p(name, value):
    """Build a single RDS Data API named parameter dict."""
    if value is None or (isinstance(value, str) and value.strip() == ""):
        return {"name": name, "value": {"isNull": True}}
    if isinstance(value, bool):
        return {"name": name, "value": {"booleanValue": value}}
    if isinstance(value, int):
        return {"name": name, "value": {"longValue": value}}
    if isinstance(value, float):
        return {"name": name, "value": {"doubleValue": value}}
    return {"name": name, "value": {"stringValue": str(value)}}


def _p_ts(name, value):
    """Timestamp parameter — uses typeHint so Aurora parses string → TIMESTAMP."""
    if not value:
        return {"name": name, "value": {"isNull": True}}
    return {"name": name, "value": {"stringValue": str(value)}, "typeHint": "TIMESTAMP"}


def execute_sql(statement, params=None):
    """Run a single SQL statement via RDS Data API."""
    kwargs = dict(
        resourceArn=CLUSTER_ARN,
        secretArn=SECRET_ARN,
        database=DATABASE,
        sql=statement,
    )
    if params:
        kwargs["parameters"] = params
    return rds.execute_statement(**kwargs)


def batch_sql(statement, param_sets):
    """
    Run a batch upsert via RDS Data API.
    Splits into chunks of 1000 (API limit per call).
    """
    if not param_sets:
        return
    for i in range(0, len(param_sets), 1000):
        rds.batch_execute_statement(
            resourceArn=CLUSTER_ARN,
            secretArn=SECRET_ARN,
            database=DATABASE,
            sql=statement,
            parameterSets=param_sets[i : i + 1000],
        )


# ---------------------------------------------------------------------------
# Schema initialisation  (idempotent — CREATE TABLE IF NOT EXISTS)
# ---------------------------------------------------------------------------

_SCHEMA_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS fact_flights (
        id                  BIGSERIAL PRIMARY KEY,
        flight_iata         VARCHAR(10),
        departure_iata      VARCHAR(5),
        arrival_iata        VARCHAR(5),
        airline_iata        VARCHAR(5),
        airline_icao        VARCHAR(5),
        aircraft_type       VARCHAR(10),
        flight_status       VARCHAR(20),
        departure_time      TIMESTAMP,
        arrival_time        TIMESTAMP,
        departure_actual    TIMESTAMP,
        arrival_actual      TIMESTAMP,
        departure_delay_min INTEGER,
        arrival_delay_min   INTEGER,
        duration_minutes    INTEGER,
        delayed_flag        INTEGER,
        city                VARCHAR(100),
        ingested_at_utc     TIMESTAMPTZ,
        UNIQUE (flight_iata, departure_time)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fact_weather_hourly (
        id               BIGSERIAL PRIMARY KEY,
        city             VARCHAR(100),
        observation_time TIMESTAMP,
        temperature_c    DECIMAL(6,2),
        humidity_pct     DECIMAL(6,2),
        precipitation_mm DECIMAL(6,2),
        wind_speed_kmh   DECIMAL(6,2),
        latitude         DECIMAL(9,6),
        longitude        DECIMAL(9,6),
        ingested_at_utc  TIMESTAMPTZ,
        UNIQUE (city, observation_time)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fact_weather_daily (
        id                  BIGSERIAL PRIMARY KEY,
        city                VARCHAR(100),
        forecast_date       DATE,
        weather_code        INTEGER,
        weather_description VARCHAR(100),
        temperature_max_c   DECIMAL(6,2),
        temperature_min_c   DECIMAL(6,2),
        latitude            DECIMAL(9,6),
        longitude           DECIMAL(9,6),
        ingested_at_utc     TIMESTAMPTZ,
        UNIQUE (city, forecast_date)
    )
    """,
    # Indexes for the main analytics join: city + time
    "CREATE INDEX IF NOT EXISTS idx_flights_city_dep  ON fact_flights (city, departure_time)",
    "CREATE INDEX IF NOT EXISTS idx_flights_status    ON fact_flights (flight_status)",
    "CREATE INDEX IF NOT EXISTS idx_weather_h_city    ON fact_weather_hourly (city, observation_time)",
    "CREATE INDEX IF NOT EXISTS idx_weather_d_city    ON fact_weather_daily  (city, forecast_date)",
]

_schema_initialised = False  # module-level flag — avoids re-running on warm invocations


def ensure_schema():
    global _schema_initialised
    if _schema_initialised:
        return
    for stmt in _SCHEMA_STATEMENTS:
        execute_sql(stmt.strip())
    _schema_initialised = True
    logger.info("Schema initialised (or already existed)")


# ---------------------------------------------------------------------------
# Flight loader
# ---------------------------------------------------------------------------

_FLIGHT_UPSERT = """
INSERT INTO fact_flights (
    flight_iata, departure_iata, arrival_iata,
    airline_iata, airline_icao, aircraft_type,
    flight_status, departure_time, arrival_time,
    departure_actual, arrival_actual,
    departure_delay_min, arrival_delay_min,
    duration_minutes, delayed_flag,
    city, ingested_at_utc
) VALUES (
    :flight_iata, :departure_iata, :arrival_iata,
    :airline_iata, :airline_icao, :aircraft_type,
    :flight_status, :departure_time, :arrival_time,
    :departure_actual, :arrival_actual,
    :departure_delay_min, :arrival_delay_min,
    :duration_minutes, :delayed_flag,
    :city, :ingested_at_utc::timestamptz
)
ON CONFLICT (flight_iata, departure_time) DO UPDATE SET
    flight_status        = EXCLUDED.flight_status,
    departure_actual     = EXCLUDED.departure_actual,
    arrival_actual       = EXCLUDED.arrival_actual,
    departure_delay_min  = EXCLUDED.departure_delay_min,
    arrival_delay_min    = EXCLUDED.arrival_delay_min,
    ingested_at_utc      = EXCLUDED.ingested_at_utc
WHERE EXCLUDED.ingested_at_utc::timestamptz > fact_flights.ingested_at_utc
"""


def load_flights(records: list[dict]) -> int:
    param_sets = [
        [
            _p("flight_iata",         r.get("flight_iata")),
            _p("departure_iata",      r.get("departure_iata")),
            _p("arrival_iata",        r.get("arrival_iata")),
            _p("airline_iata",        r.get("airline_iata")),
            _p("airline_icao",        r.get("airline_icao")),
            _p("aircraft_type",       r.get("aircraft_type")),
            _p("flight_status",       r.get("flight_status", "unknown")),
            _p_ts("departure_time",   r.get("departure_time")),
            _p_ts("arrival_time",     r.get("arrival_time")),
            _p_ts("departure_actual", r.get("departure_actual")),
            _p_ts("arrival_actual",   r.get("arrival_actual")),
            _p("departure_delay_min", r.get("departure_delay_min")),
            _p("arrival_delay_min",   r.get("arrival_delay_min")),
            _p("duration_minutes",    r.get("duration_minutes")),
            _p("delayed_flag",        r.get("delayed_flag")),
            _p("city",                r.get("city")),
            _p("ingested_at_utc",     r.get("ingested_at_utc")),
        ]
        for r in records
    ]
    batch_sql(_FLIGHT_UPSERT, param_sets)
    logger.info("Upserted %d flight records", len(param_sets))
    return len(param_sets)


# ---------------------------------------------------------------------------
# Weather loader
# ---------------------------------------------------------------------------

_HOURLY_UPSERT = """
INSERT INTO fact_weather_hourly (
    city, observation_time,
    temperature_c, humidity_pct, precipitation_mm, wind_speed_kmh,
    latitude, longitude, ingested_at_utc
) VALUES (
    :city, :observation_time,
    :temperature_c, :humidity_pct, :precipitation_mm, :wind_speed_kmh,
    :latitude, :longitude, :ingested_at_utc::timestamptz
)
ON CONFLICT (city, observation_time) DO UPDATE SET
    temperature_c    = EXCLUDED.temperature_c,
    humidity_pct     = EXCLUDED.humidity_pct,
    precipitation_mm = EXCLUDED.precipitation_mm,
    wind_speed_kmh   = EXCLUDED.wind_speed_kmh,
    ingested_at_utc  = EXCLUDED.ingested_at_utc
WHERE EXCLUDED.ingested_at_utc::timestamptz > fact_weather_hourly.ingested_at_utc
"""

_DAILY_UPSERT = """
INSERT INTO fact_weather_daily (
    city, forecast_date,
    weather_code, weather_description,
    temperature_max_c, temperature_min_c,
    latitude, longitude, ingested_at_utc
) VALUES (
    :city, :forecast_date::date,
    :weather_code, :weather_description,
    :temperature_max_c, :temperature_min_c,
    :latitude, :longitude, :ingested_at_utc::timestamptz
)
ON CONFLICT (city, forecast_date) DO UPDATE SET
    weather_code        = EXCLUDED.weather_code,
    weather_description = EXCLUDED.weather_description,
    temperature_max_c   = EXCLUDED.temperature_max_c,
    temperature_min_c   = EXCLUDED.temperature_min_c,
    ingested_at_utc     = EXCLUDED.ingested_at_utc
WHERE EXCLUDED.ingested_at_utc::timestamptz > fact_weather_daily.ingested_at_utc
"""


def load_weather(records: list[dict]) -> tuple[int, int]:
    hourly_params, daily_params = [], []

    for r in records:
        if r.get("record_type") == "hourly":
            hourly_params.append([
                _p("city",              r.get("city")),
                _p_ts("observation_time", r.get("observation_time")),
                _p("temperature_c",     r.get("temperature_c")),
                _p("humidity_pct",      r.get("humidity_pct")),
                _p("precipitation_mm",  r.get("precipitation_mm")),
                _p("wind_speed_kmh",    r.get("wind_speed_kmh")),
                _p("latitude",          r.get("latitude")),
                _p("longitude",         r.get("longitude")),
                _p("ingested_at_utc",   r.get("ingested_at_utc")),
            ])
        elif r.get("record_type") == "daily":
            daily_params.append([
                _p("city",                r.get("city")),
                _p("forecast_date",       r.get("forecast_date")),
                _p("weather_code",        r.get("weather_code")),
                _p("weather_description", r.get("weather_description")),
                _p("temperature_max_c",   r.get("temperature_max_c")),
                _p("temperature_min_c",   r.get("temperature_min_c")),
                _p("latitude",            r.get("latitude")),
                _p("longitude",           r.get("longitude")),
                _p("ingested_at_utc",     r.get("ingested_at_utc")),
            ])

    batch_sql(_HOURLY_UPSERT, hourly_params)
    batch_sql(_DAILY_UPSERT,  daily_params)
    logger.info("Upserted %d hourly + %d daily weather records",
                len(hourly_params), len(daily_params))
    return len(hourly_params), len(daily_params)


# ---------------------------------------------------------------------------
# Lambda entry point
# ---------------------------------------------------------------------------

def lambda_handler(event, context):
    """
    Triggered by S3 PUT events on the silver bucket.
    Each record = one new .json (JSON Lines) file in silver/.
    """
    ensure_schema()

    results = []
    for record in event.get("Records", []):
        bucket = record["s3"]["bucket"]["name"]
        key    = unquote_plus(record["s3"]["object"]["key"])

        if not key.endswith(".json") or not key.startswith("silver/"):
            logger.info("Skipping non-silver object: %s", key)
            continue

        try:
            obj   = s3.get_object(Bucket=bucket, Key=key)
            body  = obj["Body"].read().decode("utf-8")
            rows  = [json.loads(line) for line in body.splitlines() if line.strip()]

            if not rows:
                results.append({"key": key, "status": "skipped", "reason": "empty_file"})
                continue

            if "/flights/" in key:
                n = load_flights(rows)
                results.append({"key": key, "type": "flights", "records": n})

            elif "/weather/" in key:
                n_h, n_d = load_weather(rows)
                results.append({"key": key, "type": "weather",
                                "hourly": n_h, "daily": n_d})
            else:
                logger.warning("Unknown silver source in key: %s", key)
                results.append({"key": key, "status": "skipped", "reason": "unknown_source"})

        except Exception as e:
            logger.error("Error processing %s: %s", key, e, exc_info=True)
            results.append({"key": key, "status": "error", "error": str(e)})

    return {"statusCode": 200, "processed": results}

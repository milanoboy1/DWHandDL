"""
Data Warehouse Layer — S3 Lambda Handler
=========================================
Reads clean JSON Lines from the silver S3 bucket and writes fact-table and
dimension-table files to the data_warehouse/ prefix on the same bucket.

S3 layout
---------
  data_warehouse/
    fact_flights/city={city}/date={date}/{filename}.json
    fact_weather_hourly/city={city}/date={date}/{filename}.json
    fact_weather_daily/city={city}/date={date}/{filename}.json
    dim_airport/data.json          ← seeded from known hubs + discovered IATAs
    dim_airline/data.json          ← discovered from flights (read-merge-write)
    dim_aircraft/data.json         ← discovered from flights (read-merge-write)
    dim_city/data.json             ← static seed (4 weather cities)
    dim_weather_code/data.json     ← static WMO codes
    dim_datetime/data.json         ← one row per YYYYMMDDHH encountered
    dim_weather/data.json          ← hourly weather snapshot per city+hour

Glue catalog tables with partition projection sit on top of fact_* prefixes.
Dimension tables are simple unpartitioned single-file Glue tables.
"""

import json
import logging
import os
from datetime import datetime
from urllib.parse import unquote_plus

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3 = boto3.client("s3")

DW_BUCKET = os.environ["DW_BUCKET"]

# ---------------------------------------------------------------------------
# datetime helpers
# ---------------------------------------------------------------------------

_DAY_NAMES   = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
_MONTH_NAMES = ["January", "February", "March", "April", "May", "June",
                "July", "August", "September", "October", "November", "December"]


def _parse_dt(ts_str):
    """Parse an ISO-8601-like timestamp with or without seconds."""
    s = str(ts_str).strip()[:19].replace(" ", "T")
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    return None


def _datetime_key(ts_str):
    """Return an integer YYYYMMDDHH from an ISO-8601 timestamp; None on failure."""
    if not ts_str:
        return None
    dt = _parse_dt(ts_str)
    return int(dt.strftime("%Y%m%d%H")) if dt else None


def _datetime_row(ts_str):
    """Build a dim_datetime record dict from an ISO timestamp."""
    if not ts_str:
        return None
    dt = _parse_dt(ts_str)
    if not dt:
        return None
    return {
        "datetime_key": int(dt.strftime("%Y%m%d%H")),
        "date":         dt.strftime("%Y-%m-%d"),
        "year":         dt.year,
        "month":        dt.month,
        "day":          dt.day,
        "hour":         dt.hour,
        "day_of_week":  dt.weekday(),
        "day_name":     _DAY_NAMES[dt.weekday()],
        "month_name":   _MONTH_NAMES[dt.month - 1],
        "quarter":      (dt.month - 1) // 3 + 1,
        "is_weekend":   dt.weekday() >= 5,
    }

# ---------------------------------------------------------------------------
# Static seed data
# ---------------------------------------------------------------------------

_DIM_WEATHER_CODE = [
    {"weather_code": k, "weather_description": v}
    for k, v in {
        0: "clear_sky", 1: "mainly_clear", 2: "partly_cloudy", 3: "overcast",
        45: "fog", 48: "depositing_rime_fog",
        51: "light_drizzle", 53: "moderate_drizzle", 55: "dense_drizzle",
        61: "slight_rain", 63: "moderate_rain", 65: "heavy_rain",
        71: "slight_snowfall", 73: "moderate_snowfall", 75: "heavy_snowfall",
        80: "slight_rain_showers", 81: "moderate_rain_showers", 82: "violent_rain_showers",
        95: "thunderstorm", 96: "thunderstorm_with_slight_hail", 99: "thunderstorm_with_heavy_hail",
    }.items()
]

_DIM_CITY = [
    {"city": "zurich",    "country": "CH", "continent": "EU", "latitude": 47.3769,  "longitude": 8.5417},
    {"city": "frankfurt", "country": "DE", "continent": "EU", "latitude": 50.1109,  "longitude": 8.6821},
    {"city": "london",    "country": "GB", "continent": "EU", "latitude": 51.5074,  "longitude": -0.1278},
    {"city": "paris",     "country": "FR", "continent": "EU", "latitude": 48.8566,  "longitude": 2.3522},
]

# Hub airports pre-seeded with full metadata; arrival airports discovered from
# live flight data will be added with nulls for the metadata we don't have.
_DIM_AIRPORT_SEED = [
    {"airport_iata": "ZRH", "city": "zurich",    "city_name": "Zurich",    "country": "CH", "continent": "EU", "latitude": 47.4647, "longitude": 8.5492},
    {"airport_iata": "FRA", "city": "frankfurt", "city_name": "Frankfurt", "country": "DE", "continent": "EU", "latitude": 50.0333, "longitude": 8.5706},
    {"airport_iata": "LHR", "city": "london",    "city_name": "London",    "country": "GB", "continent": "EU", "latitude": 51.4775, "longitude": -0.4614},
    {"airport_iata": "CDG", "city": "paris",     "city_name": "Paris",     "country": "FR", "continent": "EU", "latitude": 49.0097, "longitude": 2.5479},
]


# ---------------------------------------------------------------------------
# S3 helpers
# ---------------------------------------------------------------------------

def _write_s3(bucket: str, key: str, rows: list) -> None:
    body = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows)
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=body.encode("utf-8"),
        ContentType="application/x-ndjson",
    )
    logger.info("Wrote %d rows → s3://%s/%s", len(rows), bucket, key)


def _read_s3_jsonl(bucket: str, key: str) -> list:
    """Return parsed JSON Lines from S3; empty list if key doesn't exist."""
    try:
        obj = s3.get_object(Bucket=bucket, Key=key)
        return [
            json.loads(line)
            for line in obj["Body"].read().decode("utf-8").splitlines()
            if line.strip()
        ]
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return []
        raise


# ---------------------------------------------------------------------------
# Static dimension seeding  (once per Lambda container lifetime)
# ---------------------------------------------------------------------------

_static_dims_seeded = False


def _seed_static_dims() -> None:
    """Write dim_weather_code, dim_city, and seed dim_airport on cold start."""
    global _static_dims_seeded
    if _static_dims_seeded:
        return
    _write_s3(DW_BUCKET, "data_warehouse/dim_weather_code/data.json", _DIM_WEATHER_CODE)
    _write_s3(DW_BUCKET, "data_warehouse/dim_city/data.json", _DIM_CITY)
    _upsert_dim("data_warehouse/dim_airport/data.json", _DIM_AIRPORT_SEED, "airport_iata")
    _static_dims_seeded = True
    logger.info("Static dimension tables seeded")


# ---------------------------------------------------------------------------
# Dynamic dimension upsert  (read → merge → write)
# ---------------------------------------------------------------------------

def _upsert_dim(key: str, new_rows: list, dedup_key: str) -> None:
    """
    Read existing dim file from S3, merge new_rows (new record wins on
    conflict), and write back.
    """
    existing = {r[dedup_key]: r for r in _read_s3_jsonl(DW_BUCKET, key)}
    for r in new_rows:
        existing[r[dedup_key]] = r
    _write_s3(DW_BUCKET, key, list(existing.values()))


# ---------------------------------------------------------------------------
# Key helpers
# ---------------------------------------------------------------------------

def _parse_key_parts(key: str):
    """
    Extract (city_segment, date_segment, filename) from a silver S3 key.
    Example: silver/flights/city=zurich/date=2026-06-02/flights_20260602.json
    """
    parts     = key.split("/")
    city_part = next((p for p in parts if p.startswith("city=")), None)
    date_part = next((p for p in parts if p.startswith("date=")), None)
    filename  = parts[-1]
    return city_part, date_part, filename


# ---------------------------------------------------------------------------
# Flight handler  →  fact_flights + dim_airline + dim_aircraft + dim_airport
# ---------------------------------------------------------------------------

def _handle_flights(rows: list, city_part: str, date_part: str, filename: str) -> dict:
    # ── Enrich rows with departure_datetime_key ───────────────────────────────
    dt_map = {}
    for r in rows:
        key = _datetime_key(r.get("departure_time"))
        r["departure_datetime_key"] = key
        if key is not None and key not in dt_map:
            dt_row = _datetime_row(r.get("departure_time"))
            if dt_row:
                dt_map[key] = dt_row

    # ── Fact table ────────────────────────────────────────────────────────────
    dw_key = f"data_warehouse/fact_flights/{city_part}/{date_part}/{filename}"
    _write_s3(DW_BUCKET, dw_key, rows)

    # ── dim_airline ───────────────────────────────────────────────────────────
    airline_map = {
        r["airline_iata"]: {"airline_iata": r["airline_iata"], "airline_icao": r.get("airline_icao")}
        for r in rows if r.get("airline_iata")
    }
    if airline_map:
        _upsert_dim("data_warehouse/dim_airline/data.json",
                    list(airline_map.values()), "airline_iata")

    # ── dim_aircraft ──────────────────────────────────────────────────────────
    aircraft_map = {
        r["aircraft_type"]: {"aircraft_type": r["aircraft_type"]}
        for r in rows if r.get("aircraft_type")
    }
    if aircraft_map:
        _upsert_dim("data_warehouse/dim_aircraft/data.json",
                    list(aircraft_map.values()), "aircraft_type")

    # ── dim_airport  (hub airports already seeded; discover arrival airports) ─
    discovered = {}
    for r in rows:
        for field in ("departure_iata", "arrival_iata"):
            iata = r.get(field)
            if iata and iata not in discovered:
                discovered[iata] = {
                    "airport_iata": iata,
                    "city": None, "city_name": None,
                    "country": None, "continent": None,
                    "latitude": None, "longitude": None,
                }
    if discovered:
        _upsert_dim("data_warehouse/dim_airport/data.json",
                    list(discovered.values()), "airport_iata")

    # ── dim_datetime (from departure times) ───────────────────────────────────
    if dt_map:
        _upsert_dim("data_warehouse/dim_datetime/data.json",
                    list(dt_map.values()), "datetime_key")

    return {"type": "flights", "rows": len(rows)}


# ---------------------------------------------------------------------------
# Weather handler  →  fact_weather_hourly + fact_weather_daily
# ---------------------------------------------------------------------------

def _handle_weather(rows: list, city_part: str, date_part: str, filename: str) -> dict:
    hourly = [r for r in rows if r.get("record_type") == "hourly"]
    daily  = [r for r in rows if r.get("record_type") == "daily"]
    counts = {}

    if hourly:
        # Enrich hourly rows with datetime_key and build dim_weather / dim_datetime
        city = city_part.split("=", 1)[1] if city_part else None
        date = date_part.split("=", 1)[1] if date_part else None
        dt_map = {}
        weather_map = {}
        for r in hourly:
            key = _datetime_key(r.get("observation_time"))
            r["datetime_key"] = key
            if key is not None:
                if key not in dt_map:
                    dt_row = _datetime_row(r.get("observation_time"))
                    if dt_row:
                        dt_map[key] = dt_row
                weather_key = f"{city}_{key}" if city else str(key)
                weather_map[weather_key] = {
                    "weather_key":      weather_key,
                    "city":             city,
                    "datetime_key":     key,
                    "date":             date,
                    "hour":             key % 100,
                    "temperature_c":    r.get("temperature_c"),
                    "humidity_pct":     r.get("humidity_pct"),
                    "precipitation_mm": r.get("precipitation_mm"),
                    "wind_speed_kmh":   r.get("wind_speed_kmh"),
                    "latitude":         r.get("latitude"),
                    "longitude":        r.get("longitude"),
                }

        dw_key = f"data_warehouse/fact_weather_hourly/{city_part}/{date_part}/{filename}"
        _write_s3(DW_BUCKET, dw_key, hourly)
        counts["hourly"] = len(hourly)

        if dt_map:
            _upsert_dim("data_warehouse/dim_datetime/data.json",
                        list(dt_map.values()), "datetime_key")
        if weather_map:
            _upsert_dim("data_warehouse/dim_weather/data.json",
                        list(weather_map.values()), "weather_key")

    if daily:
        dw_key = f"data_warehouse/fact_weather_daily/{city_part}/{date_part}/{filename}"
        _write_s3(DW_BUCKET, dw_key, daily)
        counts["daily"] = len(daily)

    return {"type": "weather", **counts}


# ---------------------------------------------------------------------------
# Events handler  →  fact_events + dim_venue + dim_attraction + dim_event_category
# ---------------------------------------------------------------------------

def _handle_events(rows: list, city_part: str, date_part: str, filename: str) -> dict:
    """
    Route silver events records into:
      - fact_events           (partitioned by city + date)
      - dim_venue             (upsert keyed on venue_id)
      - dim_attraction        (upsert keyed on attraction_id)
      - dim_event_category    (upsert keyed on segment+genre composite)
      - dim_datetime          (upsert keyed on datetime_key)
    """
    dt_map         = {}
    venue_map      = {}
    attraction_map = {}
    category_map   = {}

    for r in rows:
        # ── datetime_key from event_date + event_time ─────────────────────────
        date_str = r.get("event_date")
        time_str = r.get("event_time") or "00:00:00"
        ts_str   = f"{date_str}T{time_str}" if date_str else None
        key      = _datetime_key(ts_str)
        r["datetime_key"] = key
        if key is not None and key not in dt_map:
            dt_row = _datetime_row(ts_str)
            if dt_row:
                dt_map[key] = dt_row

        # ── dim_venue ─────────────────────────────────────────────────────────
        vid = r.get("venue_id")
        if vid and vid not in venue_map:
            venue_map[vid] = {
                "venue_id":        vid,
                "venue_name":      r.get("venue_name"),
                "city":            r.get("city"),
                "country":         r.get("country"),
                "country_code":    r.get("country_code"),
                "latitude":        r.get("venue_latitude"),
                "longitude":       r.get("venue_longitude"),
            }

        # ── dim_attraction ────────────────────────────────────────────────────
        aid = r.get("attraction_id")
        if aid and aid not in attraction_map:
            attraction_map[aid] = {
                "attraction_id":   aid,
                "attraction_name": r.get("attraction_name"),
                "segment":         r.get("segment"),
                "genre":           r.get("genre"),
            }

        # ── dim_event_category ────────────────────────────────────────────────
        segment   = r.get("segment") or "Unknown"
        genre     = r.get("genre")   or "Unknown"
        cat_key   = f"{segment}_{genre}"
        if cat_key not in category_map:
            category_map[cat_key] = {
                "category_key": cat_key,
                "segment":      segment,
                "genre":        genre,
                "sub_genre":    r.get("sub_genre"),
            }

    # ── Fact table ────────────────────────────────────────────────────────────
    dw_key = f"data_warehouse/fact_events/{city_part}/{date_part}/{filename}"
    _write_s3(DW_BUCKET, dw_key, rows)

    # ── Dimensions ────────────────────────────────────────────────────────────
    if venue_map:
        _upsert_dim("data_warehouse/dim_venue/data.json",
                    list(venue_map.values()), "venue_id")
    if attraction_map:
        _upsert_dim("data_warehouse/dim_attraction/data.json",
                    list(attraction_map.values()), "attraction_id")
    if category_map:
        _upsert_dim("data_warehouse/dim_event_category/data.json",
                    list(category_map.values()), "category_key")
    if dt_map:
        _upsert_dim("data_warehouse/dim_datetime/data.json",
                    list(dt_map.values()), "datetime_key")

    return {"type": "events", "rows": len(rows)}


# ---------------------------------------------------------------------------
# Lambda entry point
# ---------------------------------------------------------------------------

def lambda_handler(event, context):
    """Triggered by S3 PUT on silver/*.json files."""
    _seed_static_dims()

    results = []
    for record in event.get("Records", []):
        bucket = record["s3"]["bucket"]["name"]
        key    = unquote_plus(record["s3"]["object"]["key"])

        if not key.startswith("silver/") or not key.endswith(".json"):
            logger.debug("Skipping non-silver key: %s", key)
            continue

        try:
            obj  = s3.get_object(Bucket=bucket, Key=key)
            body = obj["Body"].read().decode("utf-8")
            rows = [json.loads(line) for line in body.splitlines() if line.strip()]

            if not rows:
                results.append({"key": key, "status": "skipped", "reason": "empty"})
                continue

            city_part, date_part, filename = _parse_key_parts(key)
            if city_part is None or date_part is None:
                logger.warning("Could not parse city/date from key: %s", key)
                results.append({"key": key, "status": "skipped", "reason": "no_partition"})
                continue

            if "/flights/" in key:
                stat = _handle_flights(rows, city_part, date_part, filename)
            elif "/weather/" in key:
                stat = _handle_weather(rows, city_part, date_part, filename)
            elif "/events/" in key:
                stat = _handle_events(rows, city_part, date_part, filename)
            else:
                logger.warning("Unknown source in silver key: %s", key)
                results.append({"key": key, "status": "skipped", "reason": "unknown_source"})
                continue

            results.append({"key": key, "status": "ok", **stat})

        except Exception as exc:
            logger.error("Error processing %s: %s", key, exc, exc_info=True)
            results.append({"key": key, "status": "error", "error": str(exc)})

    return {"statusCode": 200, "processed": results}

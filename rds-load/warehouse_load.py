"""Load the curated S3 layer into the PostgreSQL star schema (RDS).

Lambda `warehouse-load`. Every run:
  * reloads the small tables completely: dim_date, dim_virus, dim_region,
    fact_virus_weekly, fact_virus_regional
  * loads the hourly facts (ED, traffic, weather) for a range of UTC dates
    and builds dim_facility from the facility columns in those files

All writes are upserts (INSERT ... ON CONFLICT DO UPDATE), so running the
same range twice is safe and later corrections overwrite older values.

Default range: yesterday and today (UTC), plus 2 days ahead for weather
forecasts. Override with a test event, e.g. for a backfill:
    {"start": "2026-08-01", "end": "2026-08-31"}

Environment variables:
    BUCKET, DB_HOST, DB_NAME, DB_USER, DB_PASSWORD
    DB_PORT (default 5432), DB_SSL (default "true"),
    LOOKBACK_DAYS (default 1)
"""

import gzip
import json
import os
import ssl
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import boto3
from botocore.config import Config
import pg8000.dbapi

LOCAL_TZ = ZoneInfo("America/Toronto")
BATCH_SIZE = 500
# Many small files: retry dropped S3 connections instead of failing
S3_CONFIG = Config(retries={"max_attempts": 10, "mode": "adaptive"},
                   connect_timeout=10, read_timeout=30)

DIM_DATE_KEY = "curated/calendar/dim_date.jsonl"
VIRUS_WEEKLY_KEY = "curated/virus/virus_weekly.jsonl"
VIRUS_REGIONAL_KEY = "curated/virus/virus_regional.jsonl"
HOURLY_PREFIXES = {
    "ed": "curated/er_load_hourly/",
    "traffic": "curated/traffic_hourly/",
    "weather": "curated/weather_hourly/",
}
WEATHER_DAYS_AHEAD = 2

TRAFFIC_MEASURES = [
    "km_to_area_edge", "incidents_2km", "incidents_5km", "incidents_10km",
    "accidents_5km", "jams_5km", "delay_5km_s", "nearest_incident_km",
    "flow_point", "flow_speed_ratio", "flow_current_speed_kmh",
    "flow_free_flow_speed_kmh", "flow_road_closure",
]
INT_COLUMNS = {
    "incidents_2km", "incidents_5km", "incidents_10km", "accidents_5km",
    "jams_5km", "delay_5km_s", "weather_code",
}
WEATHER_MEASURES = [
    "temperature_c", "precipitation_mm", "snowfall_cm", "wind_speed_kmh",
    "relative_humidity_pct", "weather_code", "weather_description",
    "weather_category",
]


# ---------- reading S3 ----------

def read_jsonl(s3, bucket, key):
    """Rows of a JSON Lines file (plain or gzipped); [] if it is missing."""
    try:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    except s3.exceptions.NoSuchKey:
        return []
    if key.endswith(".gz"):
        body = gzip.decompress(body)
    return [json.loads(line) for line in body.decode("utf-8").splitlines()
            if line.strip()]


def read_hourly(s3, bucket, prefix, start, end):
    """All rows of the date=YYYY-MM-DD/hour=HH partitions in [start, end]."""
    rows = []
    paginator = s3.get_paginator("list_objects_v2")
    day = start
    while day <= end:
        day_prefix = f"{prefix}date={day.isoformat()}/"
        for page in paginator.paginate(Bucket=bucket, Prefix=day_prefix):
            for obj in page.get("Contents", []):
                rows.extend(read_jsonl(s3, bucket, obj["Key"]))
        day += timedelta(days=1)
    return rows


# ---------- value helpers ----------

def to_date(value):
    return date.fromisoformat(value) if value else None


def to_utc(value):
    """ISO timestamp string -> aware UTC datetime."""
    ts = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def to_int(value):
    return None if value is None else int(round(float(value)))


def to_bool(value):
    return None if value is None else bool(value)


def local_parts(ts_utc):
    """date_local and hour_local (America/Toronto) of a UTC timestamp."""
    local = ts_utc.astimezone(LOCAL_TZ)
    return local.date(), local.hour


def time_columns(row, *names):
    """hour_utc, date_local, hour_local from the first time column found."""
    for name in names:
        if row.get(name):
            ts = to_utc(row[name])
            return (ts, *local_parts(ts))
    raise ValueError(f"No time column {names} in row: {row}")


# ---------- writing PostgreSQL ----------

def upsert(cur, table, columns, keys, rows):
    """Insert rows, updating non-key columns when the key already exists."""
    if not rows:
        return 0
    updates = [c for c in columns if c not in keys]
    action = ("DO UPDATE SET " + ", ".join(f"{c} = EXCLUDED.{c}"
                                           for c in updates)
              if updates else "DO NOTHING")
    one_row = "(" + ", ".join(["%s"] * len(columns)) + ")"
    for i in range(0, len(rows), BATCH_SIZE):
        batch = rows[i:i + BATCH_SIZE]
        sql = (f"INSERT INTO {table} ({', '.join(columns)}) VALUES "
               + ", ".join([one_row] * len(batch))
               + f" ON CONFLICT ({', '.join(keys)}) {action}")
        cur.execute(sql, [v for row in batch for v in row])
    return len(rows)


def dedupe(rows, key_len):
    """Keep the last row per key (the first key_len values)."""
    return list({tuple(r[:key_len]): r for r in rows}.values())


# ---------- table builders ----------

def dim_date_rows(raw):
    return [(to_date(r["date"]), r["year"], r["month"], r["day"],
             r["weekday"], r["weekday_num"], r["is_weekend"],
             r["is_holiday"], r.get("holiday_name"),
             to_date(r["week_end_date"])) for r in raw]


def virus_weekly_rows(raw):
    return [(to_date(r["week_end_date"]), r["virus"], r["season"],
             r["surveillance_week"], to_date(r["week_start_date"]),
             to_date(r["available_from_date"]), r["tests"], r["positives"],
             r["pct_positive"], r["source_report"]) for r in raw]


def virus_regional_rows(raw):
    return [(to_date(r["week_end_date"]), r["region_code"], r["virus"],
             r["surveillance_year"], r["surveillance_week"],
             to_date(r["week_start_date"]),
             to_date(r["available_from_date"]), r["tests"], r["positives"],
             r["pct_positive"], r["source_report"]) for r in raw]


def region_rows(*row_lists):
    regions = {}
    for rows in row_lists:
        for r in rows:
            if r.get("region_code") and r.get("region_name"):
                regions[r["region_code"]] = r["region_name"]
    return sorted(regions.items())


def facility_rows(traffic, ed, known_regions):
    """dim_facility from traffic then ED rows (ED info wins)."""
    facilities = {}
    for r in traffic + ed:
        old = facilities.get(r["facility_id"], {})
        merged = {**old, **{k: v for k, v in r.items() if v is not None}}
        facilities[r["facility_id"]] = merged
    out = []
    for fid, r in sorted(facilities.items()):
        region = r.get("region_code")
        out.append((fid, r.get("facility_name") or fid,
                    r.get("establishment_name"),
                    region if region in known_regions else None,
                    r.get("city"), r.get("latitude"), r.get("longitude")))
    return out


def measure(row, column):
    value = row.get(column)
    return to_int(value) if column in INT_COLUMNS else value


def ed_rows(raw):
    return dedupe([(r["facility_id"],
                    *time_columns(r, "hour_utc", "observed_at"),
                    r.get("occupancy_pct"), to_int(r.get("patients_waiting")),
                    to_int(r.get("patients_present")),
                    to_int(r.get("stretchers_functional")),
                    to_int(r.get("stretchers_occupied")),
                    to_bool(r.get("dq_ts_invalid")),
                    to_bool(r.get("dq_ts_ambiguous")),
                    to_bool(r.get("dq_ts_nonexistent"))) for r in raw], 2)


def traffic_rows(raw):
    out = []
    for r in raw:
        values = [measure(r, c) for c in TRAFFIC_MEASURES]
        values[-1] = to_bool(values[-1])          # flow_road_closure
        if isinstance(values[8], (dict, list)):   # flow_point
            values[8] = json.dumps(values[8])
        out.append((r["facility_id"],
                    *time_columns(r, "hour_utc", "observed_at"), *values))
    return dedupe(out, 2)


def weather_rows(raw):
    return dedupe([(r["city"],
                    *time_columns(r, "hour_utc", "observation_time_utc",
                                  "observed_at"),
                    *[measure(r, c) for c in WEATHER_MEASURES],
                    bool(r.get("is_forecast")),
                    to_utc(r["snapshot_time"]) if r.get("snapshot_time")
                    else None) for r in raw], 2)


# ---------- main ----------

def load(s3, bucket, conn, start, end):
    summary = {"start": start.isoformat(), "end": end.isoformat()}
    raw = {name: read_hourly(s3, bucket, prefix, start,
                             end + timedelta(days=WEATHER_DAYS_AHEAD)
                             if name == "weather" else end)
           for name, prefix in HOURLY_PREFIXES.items()}
    regional = read_jsonl(s3, bucket, VIRUS_REGIONAL_KEY)
    weekly = read_jsonl(s3, bucket, VIRUS_WEEKLY_KEY)
    regions = region_rows(regional, raw["ed"])

    cur = conn.cursor()
    summary["dim_date"] = upsert(
        cur, "dim_date",
        ["date_key", "year", "month", "day", "weekday", "weekday_num",
         "is_weekend", "is_holiday", "holiday_name", "week_end_date"],
        ["date_key"], dim_date_rows(read_jsonl(s3, bucket, DIM_DATE_KEY)))
    summary["dim_region"] = upsert(cur, "dim_region",
                                   ["region_code", "region_name"],
                                   ["region_code"], regions)
    summary["dim_virus"] = upsert(
        cur, "dim_virus", ["virus"], ["virus"],
        [(v,) for v in sorted({r["virus"] for r in weekly + regional})])
    summary["dim_facility"] = upsert(
        cur, "dim_facility",
        ["facility_id", "facility_name", "establishment_name",
         "region_code", "city", "latitude", "longitude"],
        ["facility_id"],
        facility_rows(raw["traffic"], raw["ed"], {c for c, _ in regions}))
    summary["fact_virus_weekly"] = upsert(
        cur, "fact_virus_weekly",
        ["week_end_date", "virus", "season", "surveillance_week",
         "week_start_date", "available_from_date", "tests", "positives",
         "pct_positive", "source_report"],
        ["week_end_date", "virus"], virus_weekly_rows(weekly))
    summary["fact_virus_regional"] = upsert(
        cur, "fact_virus_regional",
        ["week_end_date", "region_code", "virus", "surveillance_year",
         "surveillance_week", "week_start_date", "available_from_date",
         "tests", "positives", "pct_positive", "source_report"],
        ["week_end_date", "region_code", "virus"],
        virus_regional_rows(regional))
    time_cols = ["hour_utc", "date_local", "hour_local"]
    summary["fact_ed_hourly"] = upsert(
        cur, "fact_ed_hourly",
        ["facility_id", *time_cols, "occupancy_pct", "patients_waiting",
         "patients_present", "stretchers_functional", "stretchers_occupied",
         "dq_ts_invalid", "dq_ts_ambiguous", "dq_ts_nonexistent"],
        ["facility_id", "hour_utc"], ed_rows(raw["ed"]))
    summary["fact_traffic_hourly"] = upsert(
        cur, "fact_traffic_hourly",
        ["facility_id", *time_cols, *TRAFFIC_MEASURES],
        ["facility_id", "hour_utc"], traffic_rows(raw["traffic"]))
    summary["fact_weather_hourly"] = upsert(
        cur, "fact_weather_hourly",
        ["city", *time_cols, *WEATHER_MEASURES, "is_forecast",
         "snapshot_time"],
        ["city", "hour_utc"], weather_rows(raw["weather"]))
    conn.commit()
    return summary


def connect():
    ssl_context = None
    if os.environ.get("DB_SSL", "true").lower() == "true":
        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE
    return pg8000.dbapi.connect(
        host=os.environ["DB_HOST"],
        port=int(os.environ.get("DB_PORT", "5432")),
        database=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        ssl_context=ssl_context,
        timeout=60,
    )


def lambda_handler(event, context):
    event = event or {}
    today = datetime.now(timezone.utc).date()
    lookback = int(os.environ.get("LOOKBACK_DAYS", "1"))
    start = to_date(event.get("start")) or today - timedelta(days=lookback)
    end = to_date(event.get("end")) or today
    conn = connect()
    try:
        s3 = boto3.client("s3", config=S3_CONFIG)
        summary = load(s3, os.environ["BUCKET"], conn, start, end)
    finally:
        conn.close()
    print(json.dumps(summary))
    return summary

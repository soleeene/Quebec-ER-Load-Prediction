"""
lambda_clean_weather.py: weather cleaning step (raw -> clean) for AWS Lambda.

Handler: lambda_clean_weather.lambda_handler
Runtime: Python 3.12+ (stdlib + boto3; pyarrow only if OUTPUT_FORMAT=parquet)
Trigger: invoked right after the weather ingestion Lambda. Best option: set this function as the
         ON SUCCESS *Lambda destination* of the ingestion function. The ingestion's return value
         ({"statusCode": 200, "saved": [<raw keys>]}) is then delivered as {"responsePayload": {...}}.
         A plain summary dict or {} also works (falls back to the current UTC hour).

Env vars:
  S3_BUCKET          (required; falls back to BUCKET, the name used by the ingestion Lambda)
  CLEAN_BUCKET       default = S3_BUCKET   -> bucket for clean + quarantine output
  S3_PREFIX          default "raw/weather"        -> RAW layer written by the ingestion Lambda
  CLEAN_PREFIX       default "clean/weather"      -> CLEAN layer written by this Lambda
  QUARANTINE_PREFIX  default "quarantine/weather" -> files that fail validation
  LOCAL_TZ           default "America/Toronto"    (timezone of the naive Open-Meteo timestamps;
                                                   must match the `timezone` param of the ingestion)
  OUTPUT_FORMAT      default "jsonl"  ("jsonl" = gzipped JSONL, no dependency; "parquet" needs pyarrow,
                                       e.g. via the AWS SDK for pandas layer)
  MAX_WORKERS        default "10"

Event options (all optional):
  {"responsePayload": {"saved": [...]}}   keys to clean (what the Lambda destination delivers)
  {"keys": [...]}                         explicit raw keys to clean
  {"date": "YYYY-MM-DD"}                  re-clean every snapshot hour of that date
  {"date": "YYYY-MM-DD", "hour": "HH"}    re-clean one snapshot
  {}                                      clean the current UTC hour's snapshot

Layout (mirrors the raw layer; same key, different prefix/extension -> reprocessing overwrites):
  raw:   {S3_PREFIX}/date=YYYY-MM-DD/hour=HH/weather_{city}.json
  clean: {CLEAN_PREFIX}/date=YYYY-MM-DD/hour=HH/weather_{city}.{jsonl.gz|parquet}
  bad:   {QUARANTINE_PREFIX}/date=YYYY-MM-DD/hour=HH/weather_{city}.json (+ .error.json)

All snapshot versions are kept: the same (city, hour) appears in many snapshots.
Deduplication to one row per (city, hour) belongs in the curated layer.
"""
from __future__ import annotations

import gzip
import io
import json
import logging
import os
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import boto3

S3_BUCKET = os.environ.get("S3_BUCKET") or os.environ.get("BUCKET", "")
CLEAN_BUCKET = os.environ.get("CLEAN_BUCKET") or S3_BUCKET
RAW_PREFIX = os.environ.get("S3_PREFIX", "raw/weather").strip("/")
CLEAN_PREFIX = os.environ.get("CLEAN_PREFIX", "clean/weather").strip("/")
QUARANTINE_PREFIX = os.environ.get("QUARANTINE_PREFIX", "quarantine/weather").strip("/")
LOCAL_TZ = ZoneInfo(os.environ.get("LOCAL_TZ", "America/Toronto"))
OUTPUT_FORMAT = os.environ.get("OUTPUT_FORMAT", "jsonl").lower()
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "10"))

log = logging.getLogger()
log.setLevel(logging.INFO)
s3 = boto3.client("s3")
UTC = timezone.utc

KEY_RE = re.compile(
    rf"^{re.escape(RAW_PREFIX)}/date=(?P<date>\d{{4}}-\d{{2}}-\d{{2}})"
    rf"/hour=(?P<hour>\d{{2}})/weather_(?P<city>.+)\.json$"
)

# --------------------------------------------------------------------------- #
# Canonical names and rules
# --------------------------------------------------------------------------- #
RENAME = {  # raw variable -> clean column (with units)
    "temperature_2m": "temperature_c",
    "precipitation": "precipitation_mm",
    "snowfall": "snowfall_cm",
    "windspeed_10m": "wind_speed_kmh",
    "relative_humidity_2m": "relative_humidity_pct",
    "weathercode": "weather_code",
}

COLUMNS = [
    "city",
    "observation_time_utc",     # UTC, ISO 8601
    "observation_time_local",   # LOCAL_TZ, ISO 8601 with offset
    "snapshot_time",            # UTC, hour of the ingestion run
    "is_forecast",              # observation_time_utc > snapshot_time
    "temperature_c",
    "precipitation_mm",
    "snowfall_cm",
    "wind_speed_kmh",
    "relative_humidity_pct",
    "weather_code",
    "weather_description",
    "weather_category",
    "latitude",
    "longitude",
    "elevation_m",
    "source_file",
    "processed_at",
]
FLOAT_COLUMNS = [
    "temperature_c", "precipitation_mm", "snowfall_cm", "wind_speed_kmh", "relative_humidity_pct",
]

RANGES = [  # (column, min, max); None = unbounded
    ("temperature_c", -90, 60),
    ("precipitation_mm", 0, None),
    ("snowfall_cm", 0, None),
    ("wind_speed_kmh", 0, 400),
    ("relative_humidity_pct", 0, 100),
]

WMO = {  # WMO code -> (description, category)
    0: ("Clear sky", "clear"),
    1: ("Mainly clear", "clear"),
    2: ("Partly cloudy", "cloudy"),
    3: ("Overcast", "cloudy"),
    45: ("Fog", "fog"),
    48: ("Depositing rime fog", "fog"),
    51: ("Light drizzle", "rain"),
    53: ("Moderate drizzle", "rain"),
    55: ("Dense drizzle", "rain"),
    56: ("Light freezing drizzle", "rain"),
    57: ("Dense freezing drizzle", "rain"),
    61: ("Slight rain", "rain"),
    63: ("Moderate rain", "rain"),
    65: ("Heavy rain", "rain"),
    66: ("Light freezing rain", "rain"),
    67: ("Heavy freezing rain", "rain"),
    71: ("Slight snow fall", "snow"),
    73: ("Moderate snow fall", "snow"),
    75: ("Heavy snow fall", "snow"),
    77: ("Snow grains", "snow"),
    80: ("Slight rain showers", "rain"),
    81: ("Moderate rain showers", "rain"),
    82: ("Violent rain showers", "rain"),
    85: ("Slight snow showers", "snow"),
    86: ("Heavy snow showers", "snow"),
    95: ("Thunderstorm", "thunderstorm"),
    96: ("Thunderstorm with slight hail", "thunderstorm"),
    99: ("Thunderstorm with heavy hail", "thunderstorm"),
}


class DataQualityError(Exception):
    """File is structurally or semantically invalid -> quarantined, not retried."""


# --------------------------------------------------------------------------- #
# Typing / time helpers
# --------------------------------------------------------------------------- #
def _to_float(v):
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _to_int(v):
    f = _to_float(v)
    return None if f is None else int(round(f))


def to_utc_list(times: list) -> list[datetime]:
    """
    Naive LOCAL_TZ timestamps -> UTC. tz-aware values are simply converted.
    DST fall-back: the ambiguous local hour appears twice in the series; the first occurrence is
    taken as fold=0 (first pass), the second as fold=1.
    """
    seen: set[str] = set()
    out = []
    for t in times:
        try:
            dt = datetime.fromisoformat(str(t).replace("Z", "+00:00"))
        except ValueError:
            raise DataQualityError(f"Unparseable timestamp: {t!r}")
        if dt.tzinfo is not None:
            out.append(dt.astimezone(UTC))
            continue
        fold = 1 if t in seen else 0
        seen.add(t)
        out.append(dt.replace(tzinfo=LOCAL_TZ, fold=fold).astimezone(UTC))
    return out


# --------------------------------------------------------------------------- #
# Transform
# --------------------------------------------------------------------------- #
def clean_rows(data: dict, city: str, snapshot_time: datetime, source_key: str) -> list[dict]:
    hourly = data.get("hourly") if isinstance(data, dict) else None
    if not isinstance(hourly, dict) or not hourly.get("time"):
        raise DataQualityError("Missing or empty 'hourly.time'")

    n = len(hourly["time"])
    for var in RENAME:
        if var not in hourly:
            raise DataQualityError(f"Missing variable '{var}'")
        if len(hourly[var]) != n:
            raise DataQualityError(
                f"Array length mismatch: '{var}' has {len(hourly[var])} values, time has {n}"
            )

    utc_times = to_utc_list(hourly["time"])
    if len(set(utc_times)) != n:
        raise DataQualityError("Duplicate observation timestamps within a single file")

    processed_at = datetime.now(UTC).isoformat()
    lat, lon, elev = (_to_float(data.get(k)) for k in ("latitude", "longitude", "elevation"))

    rows = []
    for i, utc_dt in enumerate(utc_times):
        row = {
            "city": city,
            "observation_time_utc": utc_dt.isoformat(),
            "observation_time_local": utc_dt.astimezone(LOCAL_TZ).isoformat(),
            "snapshot_time": snapshot_time.isoformat(),
            "is_forecast": utc_dt > snapshot_time,
        }
        for raw_name, clean_name in RENAME.items():
            v = hourly[raw_name][i]
            row[clean_name] = _to_int(v) if clean_name == "weather_code" else _to_float(v)

        desc, cat = WMO.get(row["weather_code"], ("Unknown", "unknown")) if row["weather_code"] is not None else (None, None)
        row["weather_description"], row["weather_category"] = desc, cat
        row.update(latitude=lat, longitude=lon, elevation_m=elev, source_file=source_key, processed_at=processed_at)
        rows.append({c: row[c] for c in COLUMNS})

    # Quality checks
    for col in FLOAT_COLUMNS + ["weather_code"]:
        if all(r[col] is None for r in rows):
            raise DataQualityError(f"Column '{col}' is entirely null")
    for col, lo, hi in RANGES:
        vals = [r[col] for r in rows if r[col] is not None]
        if lo is not None and any(v < lo for v in vals):
            raise DataQualityError(f"'{col}' has values below {lo} (min={min(vals)})")
        if hi is not None and any(v > hi for v in vals):
            raise DataQualityError(f"'{col}' has values above {hi} (max={max(vals)})")

    return rows


# --------------------------------------------------------------------------- #
# S3 I/O
# --------------------------------------------------------------------------- #
def _clean_key(date: str, hour: str, city: str) -> str:
    ext = "parquet" if OUTPUT_FORMAT == "parquet" else "jsonl.gz"
    return f"{CLEAN_PREFIX}/date={date}/hour={hour}/weather_{city}.{ext}"


def _write_rows(bucket: str, key: str, rows: list[dict]) -> None:
    if OUTPUT_FORMAT == "parquet":
        import pyarrow as pa  # provided by the AWS SDK for pandas layer
        import pyarrow.parquet as pq

        buf = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(rows), buf, compression="snappy")
        s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue(), ContentType="application/octet-stream")
        return

    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        for r in rows:
            gz.write((json.dumps(r, ensure_ascii=False) + "\n").encode("utf-8"))
    s3.put_object(
        Bucket=bucket, Key=key, Body=buf.getvalue(),
        ContentType="application/x-ndjson", ContentEncoding="gzip",
    )


def _quarantine(key: str, error: Exception) -> str:
    dest = f"{QUARANTINE_PREFIX}/{key[len(RAW_PREFIX) + 1:]}"
    s3.copy_object(Bucket=CLEAN_BUCKET, Key=dest, CopySource={"Bucket": S3_BUCKET, "Key": key})
    s3.put_object(
        Bucket=CLEAN_BUCKET,
        Key=dest + ".error.json",
        Body=json.dumps({
            "source_key": key,
            "error": str(error),
            "error_type": type(error).__name__,
            "quarantined_at": datetime.now(UTC).isoformat(),
        }).encode("utf-8"),
        ContentType="application/json",
    )
    return dest


def _list_keys(date: str, hour: str | None) -> list[str]:
    prefix = f"{RAW_PREFIX}/date={date}/" + (f"hour={int(hour):02d}/" if hour is not None else "")
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=S3_BUCKET, Prefix=prefix):
        keys += [o["Key"] for o in page.get("Contents", []) if o["Key"].endswith(".json")]
    return keys


# --------------------------------------------------------------------------- #
# Jobs
# --------------------------------------------------------------------------- #
def process_key(key: str) -> dict:
    m = KEY_RE.match(key)
    if not m:
        return {"key": key, "status": "skipped", "reason": "key does not match raw layout"}

    snapshot_time = datetime.strptime(f"{m['date']} {m['hour']}", "%Y-%m-%d %H").replace(tzinfo=UTC)
    try:
        body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
        try:
            data = json.loads(body)
        except json.JSONDecodeError as e:
            raise DataQualityError(f"Invalid JSON: {e}")

        rows = clean_rows(data, m["city"], snapshot_time, key)
        out_key = _clean_key(m["date"], m["hour"], m["city"])
        _write_rows(CLEAN_BUCKET, out_key, rows)
        return {"key": key, "status": "ok", "output": out_key, "rows": len(rows)}

    except DataQualityError as e:
        log.warning("Quarantined %s: %s", key, e)
        return {"key": key, "status": "quarantined", "reason": str(e), "quarantine_key": _quarantine(key, e)}


def resolve_keys(event: dict) -> list[str]:
    summary = event.get("responsePayload") or event  # Lambda destination wraps the result
    keys = summary.get("keys") or summary.get("saved")
    if keys:
        return list(keys)

    date, hour = summary.get("date"), summary.get("hour")
    now = datetime.now(UTC)
    if date is None and hour is None:
        date, hour = f"{now:%Y-%m-%d}", f"{now:%H}"
    elif date is None:
        date = f"{now:%Y-%m-%d}"
    return _list_keys(date, hour)


def lambda_handler(event, context):
    if not S3_BUCKET:
        raise RuntimeError("S3_BUCKET env var is required")
    event = event or {}

    keys = resolve_keys(event)
    results, failed = [], []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(process_key, k): k for k in keys}
        for fut in as_completed(futures):
            k = futures[fut]
            try:
                results.append(fut.result())
            except Exception as e:  # unexpected (S3/network/etc.): keep going, raise at the end
                log.error("Cleaning failed for %s: %s", k, e)
                failed.append(k)

    summary = {
        "output_format": OUTPUT_FORMAT,
        "files_found": len(keys),
        "ok": sum(r["status"] == "ok" for r in results),
        "quarantined": sum(r["status"] == "quarantined" for r in results),
        "skipped": sum(r["status"] == "skipped" for r in results),
        "failed": failed,
        "rows": sum(r.get("rows", 0) for r in results),
    }
    log.info(json.dumps(summary))

    if failed:  # idempotent output keys, so an async retry is safe
        raise RuntimeError(f"Cleaning failed for {len(failed)} file(s): {failed}")
    return summary


if __name__ == "__main__":
    print(lambda_handler({}, None))

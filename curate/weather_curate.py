"""
Lambda: weather curated layer (gold) -> weather_hourly.

One row per city per hour (UTC), for the two collected points (Montreal,
Quebec City). Reads the clean layer:
    clean/weather/date=YYYY-MM-DD/hour=HH/weather_{city}.jsonl.gz
Writes:
    curated/weather_hourly/date=YYYY-MM-DD/hour=HH/weather_hourly.jsonl.gz
partitioned by OBSERVATION hour (UTC), the time the weather refers to.

The clean layer keeps every snapshot version: the same (city, observation
hour) is written by many hourly snapshots, first as a forecast and later,
once the hour has passed, as an actual. This step collapses that to one row
per (city, observation hour), choosing:
    1. an actual (is_forecast = false) over a forecast, then
    2. among rows of the same kind, the latest snapshot_time (freshest).
That yields the measured value once it exists, and the most recent forecast
until then. Join it to the ED tables on (city, hour); facilities map to a
city through their region (Montreal = region 06, Quebec City = region 03).

A clean snapshot for hour S covers observation hours S-24 .. S+48, so writing
hour S touches observation-hour files on the two neighbouring days as well.
Each touched output file is read and merged on top of: only the (city,
observation hour) rows this run recomputed are overwritten, every other row
is kept, so later actuals replace the forecasts an earlier run wrote.
Re-running is therefore safe (idempotent output keys).

Invocation modes (event):
  - Success destination of clean-weather-data:
        {"responsePayload": {"saved": [<clean keys>]}}  or
        {"responsePayload": {"date": "YYYY-MM-DD", "hour": "HH"}}
  - Backfill one snapshot day:  {"date": "2026-11-10"}
  - Backfill one snapshot hour:  {"date": "2026-11-10", "hour": "14"}
  - Backfill a range of days:  {"start": "2026-08-10", "end": "2026-11-20"}
        (end optional, defaults to today UTC; curates each day oldest->newest;
         must finish within the Lambda timeout)
  - Empty event {}:    current UTC hour's snapshot
Env var: BUCKET
"""
import gzip
import json
import os
import re
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import boto3
from botocore.exceptions import ClientError

BUCKET = os.environ["BUCKET"]
CLEAN_PREFIX = "clean/weather/"
OUT_PREFIX = "curated/weather_hourly/"

# clean/weather/date=YYYY-MM-DD/hour=HH/weather_{city}.jsonl.gz
CLEAN_KEY_RE = re.compile(
    r"clean/weather/date=\d{4}-\d{2}-\d{2}/hour=\d{2}/weather_.+\.jsonl\.gz$"
)

# Columns carried through from the clean layer (unchanged), plus curated_at.
CLEAN_COLUMNS = [
    "city",
    "observation_time_utc",
    "observation_time_local",
    "snapshot_time",
    "is_forecast",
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

s3 = boto3.client("s3")


# ---------- S3 helpers ----------

def read_jsonl_gz(key):
    try:
        body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except ClientError as e:
        if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return None
        raise
    text = gzip.decompress(body).decode("utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def write_jsonl_gz(key, rows):
    lines = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n"
    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=gzip.compress(lines.encode("utf-8")),
        ContentType="application/gzip",
    )


def list_clean_keys(prefix):
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        keys += [o["Key"] for o in page.get("Contents", [])
                 if CLEAN_KEY_RE.search(o["Key"])]
    return keys


# ---------- selection ----------

def is_better(candidate, current):
    """True if candidate should win over current for one (city, observation
    hour). An actual beats a forecast; among the same kind, the latest
    snapshot_time wins."""
    if current is None:
        return True
    cand_actual = not bool(candidate.get("is_forecast"))
    cur_actual = not bool(current.get("is_forecast"))
    if cand_actual != cur_actual:
        return cand_actual
    return str(candidate.get("snapshot_time") or "") > \
        str(current.get("snapshot_time") or "")


def obs_hour_part(observation_time_utc):
    """ISO UTC timestamp -> (date, hour) partition strings, or None."""
    try:
        dt = datetime.fromisoformat(
            str(observation_time_utc).replace("Z", "+00:00")
        ).astimezone(timezone.utc)
    except (ValueError, TypeError):
        return None
    return f"{dt:%Y-%m-%d}", f"{dt:%H}"


# ---------- which clean files to read ----------

def clean_keys_from_event(event):
    payload = event.get("responsePayload") or event

    keys = payload.get("keys") or payload.get("saved")
    if keys:
        return [k for k in keys if CLEAN_KEY_RE.search(k)]

    date, hour = payload.get("date"), payload.get("hour")
    now = datetime.now(timezone.utc)
    if date is None and hour is None:
        date, hour = f"{now:%Y-%m-%d}", f"{now:%H}"
    elif date is None:
        date = f"{now:%Y-%m-%d}"

    prefix = f"{CLEAN_PREFIX}date={date}/"
    if hour is not None:
        prefix += f"hour={int(hour):02d}/"
    return list_clean_keys(prefix)


# ---------- curation ----------

def curate(event):
    """Read the clean files named by the event, pick the best row per
    (city, observation hour), and merge the result into the curated
    observation-hour files. Returns a summary."""
    keys = clean_keys_from_event(event)

    # 1. Best row per (city, observation hour) across all read snapshots.
    best = {}
    for key in keys:
        for row in read_jsonl_gz(key) or []:
            city, obs = row.get("city"), row.get("observation_time_utc")
            if not city or not obs:
                continue
            k = (city, obs)
            if is_better(row, best.get(k)):
                best[k] = row

    # 2. Bucket the chosen rows by their observation-hour partition.
    by_part = defaultdict(dict)
    for (city, obs), row in best.items():
        part = obs_hour_part(obs)
        if part:
            by_part[part][(city, obs)] = row

    # 3. Merge each partition on top of its existing curated file.
    curated_at = datetime.now(timezone.utc).isoformat()
    files_written, rows_updated = 0, 0
    for (date, hour), new_rows in by_part.items():
        out_key = f"{OUT_PREFIX}date={date}/hour={hour}/weather_hourly.jsonl.gz"
        merged = {
            (r.get("city"), r.get("observation_time_utc")): r
            for r in (read_jsonl_gz(out_key) or [])
        }
        changed = 0
        for k, row in new_rows.items():
            if is_better(row, merged.get(k)):
                clean_row = {c: row.get(c) for c in CLEAN_COLUMNS}
                clean_row["curated_at"] = curated_at
                merged[k] = clean_row
                changed += 1
        rows = sorted(
            merged.values(),
            key=lambda r: (r.get("city") or "",
                           str(r.get("observation_time_utc") or "")),
        )
        write_jsonl_gz(out_key, rows)
        files_written += 1
        rows_updated += changed

    return {
        "clean_files": len(keys),
        "observation_keys": len(best),
        "hours_written": files_written,
        "rows_updated": rows_updated,
    }


def backfill_range(start_day, end_day):
    """Curate every snapshot day from start_day to end_day (inclusive),
    oldest to newest, so later days' actuals replace earlier forecasts via
    the per-day merge-on-top. Used by the {"start","end"} event."""
    start = date.fromisoformat(start_day)
    end = date.fromisoformat(end_day) if end_day else datetime.now(timezone.utc).date()

    days, hours_written, rows_updated = 0, 0, 0
    d = start
    while d <= end:
        s = curate({"date": d.isoformat()})
        days += 1
        hours_written += s["hours_written"]
        rows_updated += s["rows_updated"]
        d += timedelta(days=1)
    return {"days": days, "hours_written": hours_written, "rows_updated": rows_updated}


def lambda_handler(event, context):
    event = event or {}
    payload = event.get("responsePayload") or event

    # Range backfill: one test event curates a whole span of snapshot days.
    if payload.get("start"):
        summary = backfill_range(payload["start"], payload.get("end"))
    else:
        summary = curate(event)
    return {"statusCode": 200, **summary}

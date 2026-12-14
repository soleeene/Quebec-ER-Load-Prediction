"""
Lambda: ED load curated layer (gold) -> er_load_hourly.

One row per emergency department per hour (the hour the MSSS data refers to),
built only from the fields the ED-load HISTORY endpoint provides. Reads the
clean layer written by clean-ed-load.py:
    clean/ed-load/facilities/facilities.jsonl.gz
    clean/ed-load/er_hourly_history/year=YYYY/month=MM/day=DD/history.jsonl.gz
Writes, partitioned by OBSERVATION hour (UTC), the hour the data refers to:
    curated/er_load_hourly/date=YYYY-MM-DD/hour=HH/er_load_hourly.jsonl.gz

History measures, plus stretchers from `now`
---------------------------------------------
The clean history keeps one row per (facility, observed hour), carried back
from the API's /history endpoint. That endpoint exposes three measures:
    occ_pct   -> occupancy_pct
    waiting   -> patients_waiting
    present   -> patients_present
The stretcher counts (functional and occupied) come from two clean sources:
    stretchers_functional
    stretchers_occupied
  - For the older study period, the one-off CSV backfill (backfill-ed-load.py)
    wrote civ_fonct/civ_occ straight into the clean HISTORY day files, so the
    history row already carries them.
  - For the recent period there is no history stretcher value, so we read the
    hourly `now` snapshots. Each `now` row carries both the hour it was fetched
    and the `observed_at` hour it refers to; we key them by (facility_id,
    observed hour) and fill the gap.
A history value wins; `now` only fills where history is null. Hours with
neither (no CSV backfill and never captured by a `now` snapshot) keep them
null. Every other richer `now` field (doctor-wait, average stays, ...) is
still left out. Join this table to the weather, traffic and calendar tables on
(facility_id, hour) or (city, hour); facilities map to a city through their
region (Montreal = region 06, Quebec City = region 03), the same convention
the other curated layers use.

Each clean history file holds one UTC day of observed hours for all
facilities, so curating a day reads exactly that day's file and spreads its
rows across the 24 output hour files of that day. Each output file is read
and merged on top of: only the (facility_id, observed hour) rows this run
recomputed are overwritten, every other row is kept. Re-running is therefore
safe (idempotent output keys).

Invocation modes (event):
  - Success destination of clean-ed-load:
        {"responsePayload": {"fetched_at": "...", "history_days_written": N}}
        (curates the clean days touched by that run; falls back to the fetch
         day and the day before, the window a refresh normally updates)
  - Backfill one day:  {"date": "2026-11-10"}   (UTC day of the observed hour)
  - Backfill a range:  {"start": "2026-08-10", "end": "2026-11-20"}
        (end optional, defaults to today UTC; curates each day oldest->newest;
         must finish within the Lambda timeout)
  - Empty event {}:    the current UTC day and the day before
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
CLEAN_PREFIX = "clean/ed-load/"
FACILITIES_KEY = CLEAN_PREFIX + "facilities/facilities.jsonl.gz"
HISTORY_PREFIX = CLEAN_PREFIX + "er_hourly_history/"
NOW_PREFIX = CLEAN_PREFIX + "er_hourly_now/"
OUT_PREFIX = "curated/er_load_hourly/"

# clean/ed-load/er_hourly_history/year=YYYY/month=MM/day=DD/history.jsonl.gz
HISTORY_KEY_RE = re.compile(
    r"er_hourly_history/year=(\d{4})/month=(\d{2})/day=(\d{2})/history\.jsonl\.gz$"
)

# Region code -> city, same mapping as the traffic and weather curated layers.
REGION_CITY = {"06": "montreal", "03": "quebec_city"}

# The three measures the ED-load /history endpoint provides (clean names).
HISTORY_MEASURES = ["occupancy_pct", "patients_waiting", "patients_present"]

# Stretcher counts only the `now` snapshots carry (clean names); attached to a
# history row when a `now` snapshot observed the same (facility, hour).
NOW_MEASURES = ["stretchers_functional", "stretchers_occupied"]

# Data-quality flags carried through from the clean layer, when present.
DQ_FLAGS = ["dq_ts_invalid", "dq_ts_ambiguous", "dq_ts_nonexistent"]

s3 = boto3.client("s3")
_facilities = None  # {facility_id: {attributes}}, reused while the Lambda is warm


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


# ---------- facilities ----------

def load_facilities():
    """facility_id -> the descriptive attributes a curated ED row carries."""
    global _facilities
    if _facilities is None:
        mapping = {}
        for f in read_jsonl_gz(FACILITIES_KEY) or []:
            fid = f.get("facility_id")
            if fid is None:
                continue
            region = f.get("region_code")
            mapping[str(fid)] = {
                "facility_name": f.get("facility_name"),
                "establishment_name": f.get("establishment_name"),
                "region_code": region,
                "region_name": f.get("region_name"),
                "city": REGION_CITY.get(region),
                "latitude": f.get("latitude"),
                "longitude": f.get("longitude"),
            }
        _facilities = mapping
    return _facilities


# ---------- time ----------

def obs_hour_part(observed_at_utc):
    """ISO UTC timestamp -> (date, hour) partition strings, or None."""
    try:
        dt = datetime.fromisoformat(
            str(observed_at_utc).replace("Z", "+00:00")
        ).astimezone(timezone.utc)
    except (ValueError, TypeError):
        return None
    return f"{dt:%Y-%m-%d}", f"{dt:%H}"


def history_key(day):
    """Clean history file of one UTC observed day ("YYYY-MM-DD")."""
    y, m, d = day.split("-")
    return f"{HISTORY_PREFIX}year={y}/month={m}/day={d}/history.jsonl.gz"


def now_fetch_day_prefix(fetch_day):
    """Clean `now` prefix for all hours of one UTC fetch day ("YYYY-MM-DD")."""
    y, m, d = fetch_day.split("-")
    return f"{NOW_PREFIX}year={y}/month={m}/day={d}/"


def list_keys(prefix):
    """Every object key under a prefix (paginated)."""
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])
    return keys


def load_now_stretchers(observed_day):
    """Stretcher counts observed on `observed_day` (UTC), from the clean `now`
    snapshots. Returns {(facility_id, observed_at): {stretcher fields}}.

    `now` files are partitioned by FETCH hour (UTC), while a row's `observed_at`
    is the hour it refers to. An hour observed on day D can be captured by a
    snapshot fetched on D or D+1, so both fetch days are scanned. When several
    snapshots observed the same (facility, hour), the latest fetch wins."""
    base = date.fromisoformat(observed_day)
    fetch_days = [base.isoformat(), (base + timedelta(days=1)).isoformat()]

    best = {}  # (fid, observed_at) -> (fetched_at, stretcher fields)
    for fetch_day in fetch_days:
        for key in list_keys(now_fetch_day_prefix(fetch_day)):
            if not key.endswith("now.jsonl.gz"):
                continue
            for r in read_jsonl_gz(key) or []:
                fid, observed_at = r.get("facility_id"), r.get("observed_at")
                if fid is None or not observed_at:
                    continue
                part = obs_hour_part(observed_at)
                if part is None or part[0] != observed_day:
                    continue  # observed on another UTC day; its own day owns it
                k = (str(fid), observed_at)
                fetched_at = r.get("fetched_at") or ""
                if k not in best or fetched_at >= best[k][0]:
                    best[k] = (fetched_at, {c: r.get(c) for c in NOW_MEASURES})
    return {k: v[1] for k, v in best.items()}


# ---------- which clean days to curate ----------

def days_from_event(event):
    """List of UTC observed days ("YYYY-MM-DD") the event asks to curate."""
    payload = event.get("responsePayload") or event
    now = datetime.now(timezone.utc)

    if payload.get("date"):
        return [payload["date"]]

    # Clean-Lambda destination: curate the fetch day and the day before, the
    # window an hourly refresh normally rewrites (an hour's data can land on
    # the previous UTC day once converted from Quebec local time).
    fetched = payload.get("fetched_at")
    base = None
    if fetched:
        try:
            base = datetime.fromisoformat(
                str(fetched).replace("Z", "+00:00")
            ).astimezone(timezone.utc).date()
        except (ValueError, TypeError):
            base = None
    if base is None:
        base = now.date()
    return [(base - timedelta(days=1)).isoformat(), base.isoformat()]


# ---------- curation ----------

def curate_day(observed_day, facilities):
    """Curate every observed hour that falls on `observed_day` (UTC).

    Reads the clean history file of that day, projects each row to the
    history-only columns plus facility attributes, and merges the result
    into the curated hour files. Returns a summary for the day."""
    rows = read_jsonl_gz(history_key(observed_day))
    if rows is None:
        return {"day": observed_day, "hours_written": 0, "rows_updated": 0,
                "clean_rows": 0, "stretcher_rows": 0}

    curated_at = datetime.now(timezone.utc).isoformat()
    stretchers = load_now_stretchers(observed_day)
    stretcher_hits = 0

    # Bucket the projected rows by their observation-hour partition.
    by_part = defaultdict(dict)
    for r in rows:
        fid, observed_at = r.get("facility_id"), r.get("observed_at")
        if fid is None or not observed_at:
            continue  # rows without a usable key cannot be partitioned by hour
        part = obs_hour_part(observed_at)
        if part is None:
            continue

        attrs = facilities.get(str(fid), {})
        out = {
            "hour_utc": observed_at,
            "date": part[0],
            "hour": part[1],
            "observed_at_local": r.get("observed_at_local"),
            "facility_id": str(fid),
            "facility_name": attrs.get("facility_name"),
            "establishment_name": attrs.get("establishment_name"),
            "region_code": attrs.get("region_code"),
            "region_name": attrs.get("region_name"),
            "city": attrs.get("city"),
            "latitude": attrs.get("latitude"),
            "longitude": attrs.get("longitude"),
        }
        for col in HISTORY_MEASURES:
            out[col] = r.get(col)
        # Stretchers: prefer the history row's own value (the one-off CSV
        # backfill wrote civ_fonct/civ_occ into the clean history for the older
        # study period); fall back to a `now` snapshot of the same hour for the
        # recent period, where history has none. Count a hit when either source
        # supplied at least one stretcher value.
        now_vals = stretchers.get((str(fid), observed_at)) or {}
        hit = False
        for col in NOW_MEASURES:
            val = r.get(col)
            if val is None:
                val = now_vals.get(col)
            out[col] = val
            if val is not None:
                hit = True
        if hit:
            stretcher_hits += 1
        for col in DQ_FLAGS:
            out[col] = r.get(col)
        out["curated_at"] = curated_at
        by_part[part][(str(fid), observed_at)] = out

    # Merge each hour partition on top of its existing curated file.
    hours_written, rows_updated = 0, 0
    for (d, hour), new_rows in by_part.items():
        out_key = f"{OUT_PREFIX}date={d}/hour={hour}/er_load_hourly.jsonl.gz"
        merged = {
            (str(r.get("facility_id")), r.get("hour_utc")): r
            for r in (read_jsonl_gz(out_key) or [])
        }
        for k, row in new_rows.items():
            merged[k] = row
        ordered = sorted(
            merged.values(),
            key=lambda r: (r.get("city") or "~", str(r.get("facility_id") or "")),
        )
        write_jsonl_gz(out_key, ordered)
        hours_written += 1
        rows_updated += len(new_rows)

    return {"day": observed_day, "hours_written": hours_written,
            "rows_updated": rows_updated, "clean_rows": len(rows),
            "stretcher_rows": stretcher_hits}


def backfill_range(start_day, end_day, facilities):
    """Curate every observed day from start_day to end_day (inclusive),
    oldest to newest. Used by the {"start","end"} event."""
    start = date.fromisoformat(start_day)
    end = date.fromisoformat(end_day) if end_day else datetime.now(timezone.utc).date()

    days, hours_written, rows_updated, stretcher_rows = 0, 0, 0, 0
    d = start
    while d <= end:
        s = curate_day(d.isoformat(), facilities)
        days += 1
        hours_written += s["hours_written"]
        rows_updated += s["rows_updated"]
        stretcher_rows += s["stretcher_rows"]
        d += timedelta(days=1)
    return {"days": days, "hours_written": hours_written,
            "rows_updated": rows_updated, "stretcher_rows": stretcher_rows}


def lambda_handler(event, context):
    event = event or {}
    payload = event.get("responsePayload") or event
    facilities = load_facilities()

    # Range backfill: one event curates a whole span of observed days.
    if payload.get("start"):
        summary = backfill_range(payload["start"], payload.get("end"), facilities)
    else:
        per_day = [curate_day(day, facilities) for day in days_from_event(event)]
        summary = {
            "days": len(per_day),
            "hours_written": sum(s["hours_written"] for s in per_day),
            "rows_updated": sum(s["rows_updated"] for s in per_day),
            "stretcher_rows": sum(s["stretcher_rows"] for s in per_day),
            "by_day": per_day,
        }

    return {"statusCode": 200, "facilities": len(facilities), **summary}

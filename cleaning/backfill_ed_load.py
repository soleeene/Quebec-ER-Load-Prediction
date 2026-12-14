"""
lambda_backfill_function.py: ONE-OFF import of historical ER CSV exports into the CLEAN history.

Handler: lambda_backfill_function.lambda_handler
Runtime: Python 3.12+ (stdlib + boto3 only)
Package: deploy this file together with the clean Lambda's code, saved as
         lambda_clean_function.py in the same function (Lambda console: File > New file, paste).
         The cleaning (column names, types, Quebec time -> UTC) is reused from it, so backfilled
         rows are identical in shape to the ones the clean Lambda writes.
Trigger: run once, manually (console "Test" button with {} or `aws lambda invoke`).
         Re-running is safe: it gives the same result.
Sizing:  1024 MB memory / 5 min timeout.

What it does:
  1. Reads the two CSV exports:
       {raw}/backfill/er-hourly.csv                     ts_local, facility_id, facility_name, region_code,
                                                        region_name, slug, stretcher_occupancy_pct, waiting, present
       {raw}/backfill/archive-120-urgences-horaire.csv  facility_id, ts, civ_fonct, civ_occ, occ_pct, p24h,
                                                        p48h, present, waiting, dms_amb_min, dms_civ_min
     Timestamps in both files are naive Quebec local time, like the API's `ts`.
  2. Merges both files on (facility_id, ts) field by field (a value present in one file fills the
     gap in the other). Descriptive columns (facility_name, region_*, slug) are dropped: they live
     in the facilities table.
  3. Cleans the rows and merges them INTO the clean history, one file per UTC day (all facilities):
       {clean}/er_hourly_history/year=YYYY/month=MM/day=DD/history.{ext}
     Rows already in the day files (API data) win on overlap; nothing already there is removed.
     The clean Lambda only rewrites the days in the API window and always merges on top of what is
     there, so the backfill is never erased.
  4. Also moves rows from clean files of the previous per-facility layout
     ({clean}/er_hourly_history/facility_id={id}/history.{ext}), if any, into the day files (they
     win over the CSVs). Those old files are left in place; delete them after checking the result.

Run it when the clean Lambda is not running (not right after the hourly ingestion), so both do not
write the same file at the same time.

Env vars (same meaning as in the clean Lambda):
  S3_BUCKET        default "dwdl-quebec-ed-load"
  S3_PREFIX        default "raw/ed-load"     -> RAW layer (CSV location: {S3_PREFIX}/backfill/)
  CLEAN_PREFIX     default "clean/ed-load"   -> CLEAN layer
  OUTPUT_FORMAT    must match the clean Lambda ("jsonl" default, or "parquet")
  ER_HOURLY_KEY    default "{S3_PREFIX}/backfill/er-hourly.csv"
  ARCHIVE_KEY      default "{S3_PREFIX}/backfill/archive-120-urgences-horaire.csv"
  MAX_WORKERS      default "10"  (parallel day-file writes)

Event options (override the env vars): {"er_hourly_key": "...", "archive_key": "..."}
"""
from __future__ import annotations

import csv
import io
import json
import logging
import os
import re

os.environ.setdefault("S3_BUCKET", "dwdl-quebec-ed-load")
os.environ.setdefault("S3_PREFIX", "raw/ed-load")
os.environ.setdefault("CLEAN_PREFIX", "clean/ed-load")

try:
    import lambda_clean_function as clean  # the clean Lambda's code, deployed next to this file
except ModuleNotFoundError as _e:
    if _e.name != "lambda_clean_function":
        raise  # the clean module exists but one of ITS imports failed: show that error
    _here = os.path.dirname(os.path.abspath(__file__))
    _local = os.path.join(_here, "clean-ed-load.py")  # local run from the repository
    if not os.path.exists(_local):
        raise ImportError(
            "The backfill needs the clean Lambda's code in the same function: add a file named "
            f"'lambda_clean_function.py' (content of clean-ed-load.py) next to this one. "
            f"Files found in {_here}: {sorted(os.listdir(_here))}"
        ) from None
    import importlib.util

    _spec = importlib.util.spec_from_file_location("lambda_clean_function", _local)
    clean = importlib.util.module_from_spec(_spec)
    _spec.loader.exec_module(clean)

S3_PREFIX = os.environ["S3_PREFIX"].strip("/")
ER_HOURLY_KEY = os.environ.get("ER_HOURLY_KEY", f"{S3_PREFIX}/backfill/er-hourly.csv")
ARCHIVE_KEY = os.environ.get("ARCHIVE_KEY", f"{S3_PREFIX}/backfill/archive-120-urgences-horaire.csv")

log = logging.getLogger()
log.setLevel(logging.INFO)
s3 = clean.s3

# CSV column -> raw API column (names understood by the clean Lambda's RENAME mapping).
# Each source: (timestamp column, {value column: raw API name}, columns deliberately ignored)
SOURCES = {
    "er_hourly": (
        "ts_local",
        {"stretcher_occupancy_pct": "occ_pct", "waiting": "waiting", "present": "present"},
        {"facility_name", "region_code", "region_name", "slug"},
    ),
    "archive": (
        "ts",
        {
            "civ_fonct": "civFonct",
            "civ_occ": "civOcc",
            "occ_pct": "occ_pct",
            "p24h": "p24h",
            "p48h": "p48h",
            "present": "present",
            "waiting": "waiting",
            "dms_amb_min": "dmsAmbMin",
            "dms_civ_min": "dmsCiviereMin",
        },
        set(),
    ),
}


def _num(value: str):
    """CSV cell -> int/float, or None if empty or unparsable."""
    value = (value or "").strip()
    if not value:
        return None
    try:
        return int(value)
    except ValueError:
        try:
            return float(value)
        except ValueError:
            return None


def _read_csv(key: str) -> csv.DictReader:
    body = s3.get_object(Bucket=clean.S3_BUCKET, Key=key)["Body"].read()
    return csv.DictReader(io.StringIO(body.decode("utf-8-sig"), newline=""))


def merge_source(merged: dict[str, dict[str, dict]], reader: csv.DictReader, source: str, stats: dict) -> None:
    """Add one CSV into merged[facility_id][ts]. Later sources overwrite conflicting values (counted)."""
    ts_col, value_map, ignored = SOURCES[source]
    header = set(reader.fieldnames or [])
    missing = ({"facility_id", ts_col} | value_map.keys()) - header
    if missing:
        raise ValueError(f"{source}: missing CSV columns {sorted(missing)}")
    unknown = header - {"facility_id", ts_col} - value_map.keys() - ignored
    if unknown:
        log.warning("%s: ignoring unexpected CSV columns %s", source, sorted(unknown))

    rows = skipped = 0
    for raw in reader:
        fid, ts = (raw.get("facility_id") or "").strip(), (raw.get(ts_col) or "").strip()
        if not fid or not ts:
            skipped += 1
            continue
        rows += 1
        row = merged.setdefault(fid, {}).setdefault(ts, {"facility_id": fid, "ts": ts})
        for col, api_name in value_map.items():
            v = _num(raw[col])
            if v is None:
                continue
            old = row.get(api_name)
            if old is not None and old != v:
                stats["conflicts"] += 1
            row[api_name] = v
    stats[f"{source}_rows"] = rows
    stats[f"{source}_skipped"] = skipped


_OLD_LAYOUT_RE = re.compile(r"/er_hourly_history/facility_id=[^/]+/history\.(?:jsonl\.gz|parquet)$")


def _old_layout_rows() -> tuple[list[dict], list[str]]:
    """Rows from clean files of the previous per-facility layout (er_hourly_history/facility_id={id}/)."""
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=clean.S3_BUCKET, Prefix=clean._clean_key("er_hourly_history", "facility_id=")):
        keys += [o["Key"] for o in page.get("Contents", []) if _OLD_LAYOUT_RE.search(o["Key"])]
    rows = []
    for key in keys:
        rows.extend(clean._read_rows(key) or [])
    return rows, keys


def lambda_handler(event, context):
    event = event or {}
    keys = {
        "er_hourly": event.get("er_hourly_key") or ER_HOURLY_KEY,
        "archive": event.get("archive_key") or ARCHIVE_KEY,
    }

    # er_hourly first, archive second: on a conflicting value the archive wins (none in the
    # current exports; the count is reported so a mismatch would be visible).
    merged: dict[str, dict[str, dict]] = {}
    stats: dict = {"conflicts": 0}
    for source in ("er_hourly", "archive"):
        merge_source(merged, _read_csv(keys[source]), source, stats)

    rows = [
        clean.clean_fact_row(r, "history", default_facility_id=fid)
        for fid, by_ts in merged.items() for r in by_ts.values()
    ]
    # Priority (last wins): CSV rows < old per-facility clean files < rows already in the day files
    old_rows, old_keys = _old_layout_rows()
    days, days_failed, applied = clean.merge_into_history_days(rows + old_rows, existing_wins=True)

    result = {
        "sources": keys,
        "target": clean.history_day_key("YYYY-MM-DD"),
        **stats,
        "facilities": len(merged),
        "backfill_rows": len(rows),
        "old_layout_files": len(old_keys),
        "old_layout_rows": len(old_rows),
        "days_written": days,
        "days_failed": days_failed,  # re-running the backfill is safe
    }
    log.info(json.dumps(result))
    return result


if __name__ == "__main__":
    print(lambda_handler({}, None))

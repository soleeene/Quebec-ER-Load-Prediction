"""
lambda_clean_function.py: Quebec ER load cleaning step (raw -> clean) for AWS Lambda.

Handler: lambda_clean_function.lambda_handler
Runtime: Python 3.12+ (stdlib + boto3; pyarrow only if OUTPUT_FORMAT=parquet)
Trigger: invoked right after the ingestion Lambda. Best option: set this function as the
         ON SUCCESS *Lambda destination* of the ingestion function (EventBridge invokes it
         asynchronously, so destinations work). The ingestion's return value is then
         delivered as {"responsePayload": {...}}. A plain summary dict or {} also works.

Env vars:
  S3_BUCKET        (required)
  S3_PREFIX        default "er-load"        -> RAW layer written by the ingestion Lambda
  CLEAN_PREFIX     default "er-load-clean"  -> CLEAN layer written by this Lambda
  LOCAL_TZ         default "America/Toronto" (timezone of the naive MSSS timestamps)
  OUTPUT_FORMAT    default "jsonl"  ("jsonl" = gzipped JSONL, no dependency; "parquet" needs pyarrow,
                                     e.g. via the AWS SDK for pandas layer)
  MAX_WORKERS      default "10"
  FORCE_HISTORY    default "0"      -> "1" re-applies ALL raw history versions on every run

History versions:
  The ingestion Lambda keeps one raw history snapshot per refresh
  (history/facility_id={id}/history-{fetched_at}.jsonl.gz; a legacy history.jsonl.gz is treated
  as the oldest version). The clean history is stored as ONE FILE PER UTC DAY (all facilities,
  day of observed_at). A run only reads and rewrites the days present in the raw rows it applies,
  merging them ON TOP of what each day file already holds (raw wins on (facility_id, observed_at)).
  Nothing is ever removed, so rows written once by the backfill Lambda from the CSV exports, or
  older hours that left the API window, are kept.
    - normal run: newest raw version of each facility (~ last week of days)
    - force_history, or no day file yet: every raw version, oldest -> newest
  Rows with an unusable timestamp go to a separate file (er_hourly_history_invalid_ts/).
  To really start over, delete the clean history folder first (and re-run the backfill).

Event options (all optional):
  {"force_history": true}   re-apply every raw history version on top of the clean history
  {"fetched_at": "..."}     clean the `now` file of that fetch hour (default: from the ingestion summary)

Clean layout:
  {clean}/facilities/facilities.{ext}
  {clean}/er_hourly_now/year=YYYY/month=MM/day=DD/hour=HH/now.{ext}      (partitioned by fetch hour, UTC)
  {clean}/er_hourly_history/year=YYYY/month=MM/day=DD/history.{ext}   (UTC day of observed_at,
                                                                      all facilities; also written
                                                                      by the one-off backfill Lambda)
  {clean}/er_hourly_history_invalid_ts/history.{ext}                  (rows without a usable timestamp)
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

S3_BUCKET = os.environ.get("S3_BUCKET", "")
RAW_PREFIX = os.environ.get("S3_PREFIX", "er-load").strip("/")
CLEAN_PREFIX = os.environ.get("CLEAN_PREFIX", "er-load-clean").strip("/")
LOCAL_TZ = ZoneInfo(os.environ.get("LOCAL_TZ", "America/Toronto"))
OUTPUT_FORMAT = os.environ.get("OUTPUT_FORMAT", "jsonl").lower()
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "10"))
FORCE_HISTORY = os.environ.get("FORCE_HISTORY", "0") == "1"

log = logging.getLogger()
log.setLevel(logging.INFO)
s3 = boto3.client("s3")
UTC = timezone.utc

# --------------------------------------------------------------------------- #
# Canonical names: ONE mapping applied to every table (raw name -> clean name)
# --------------------------------------------------------------------------- #
RENAME = {
    # keys / facility attributes
    "id": "facility_id",
    "facility_id": "facility_id",
    "name": "facility_name",
    "establishment": "establishment_name",
    "regionCode": "region_code",
    "region_code": "region_code",
    "region": "region_name",
    "region_name": "region_name",
    "address": "address",
    "lat": "latitude",
    "lng": "longitude",
    "phone": "phone",
    "slug": "slug",
    # ER metrics (now + history)
    "civFonct": "stretchers_functional",
    "civOcc": "stretchers_occupied",
    "occPct": "occupancy_pct",
    "occ_pct": "occupancy_pct",
    "p24h": "patients_over_24h",
    "p48h": "patients_over_48h",
    "present": "patients_present",
    "waiting": "patients_waiting",
    "dmsCiviereMin": "avg_stay_stretcher_min",
    "dmsAmbMin": "avg_stay_ambulatory_min",
    "docWaitMin": "doctor_wait_min",
    "docWaitingDoc": "patients_waiting_doctor",
    "docWaitAt": "doctor_wait_observed_at",
    # timestamps
    "ts": "observed_at",
    "_fetched_at": "fetched_at",
}

# Fact tables (now + history) share exactly these columns, in this order.
# Columns that a source does not provide are written as null.
FACT_COLUMNS = [
    "facility_id",
    "observed_at",             # UTC, ISO 8601
    "observed_at_local",       # America/Toronto, ISO 8601 with offset
    "fetched_at",              # UTC (only available for `now`)
    "source",                  # "now" | "history"
    "occupancy_pct",
    "patients_waiting",
    "patients_present",
    "stretchers_functional",
    "stretchers_occupied",
    "patients_over_24h",
    "patients_over_48h",
    "avg_stay_stretcher_min",
    "avg_stay_ambulatory_min",
    "doctor_wait_min",
    "patients_waiting_doctor",
    "doctor_wait_observed_at", # UTC, ISO 8601
    "dq_ts_invalid",
    "dq_ts_ambiguous",
    "dq_ts_nonexistent",
]
FACILITY_COLUMNS = [
    "facility_id", "facility_name", "establishment_name", "region_code", "region_name",
    "address", "latitude", "longitude", "phone", "slug",
]
INT_COLUMNS = {
    "occupancy_pct", "patients_waiting", "patients_present", "stretchers_functional",
    "stretchers_occupied", "patients_over_24h", "patients_over_48h", "avg_stay_stretcher_min",
    "avg_stay_ambulatory_min", "doctor_wait_min", "patients_waiting_doctor",
}
FLOAT_COLUMNS = {"latitude", "longitude"}
# Descriptive attributes live in the facilities table only (join on facility_id).
FACT_DROP = {"facility_name", "establishment_name", "region_code", "region_name"}


# --------------------------------------------------------------------------- #
# Renaming / typing
# --------------------------------------------------------------------------- #
def _snake(name: str) -> str:
    s = re.sub(r"(.)([A-Z][a-z]+)", r"\1_\2", name)
    return re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s).lower()


def rename_row(raw: dict) -> dict:
    out = {}
    for k, v in raw.items():
        new = RENAME.get(k)
        if new is None:
            new = _snake(k)
            log.warning("Unmapped raw column %r -> %r (add it to RENAME)", k, new)
        out[new] = v
    return out


def _to_int(v):
    if v is None or v == "":
        return None
    try:
        return int(round(float(v)))
    except (TypeError, ValueError):
        return None


def _to_float(v):
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


# --------------------------------------------------------------------------- #
# Time handling
# --------------------------------------------------------------------------- #
def parse_utc(value) -> datetime | None:
    """Parse a timestamp that is known to be UTC (naive values are assumed UTC)."""
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def localize(value, fetched_at: datetime | None = None):
    """
    Convert a timestamp to UTC.
      - tz-aware input is simply converted.
      - naive input is interpreted as LOCAL_TZ (Quebec time).
    DST edge cases:
      - ambiguous hour (fall back, the local hour happens twice): if `fetched_at` is known, pick the
        latest candidate that is not after it; otherwise take the first occurrence. Always flagged.
      - non-existent hour (spring forward): shifted by zoneinfo, flagged.
    Returns (utc_dt, ambiguous, nonexistent) or None if the value cannot be parsed.
    """
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is not None:
        return dt.astimezone(UTC), False, False

    d0 = dt.replace(tzinfo=LOCAL_TZ, fold=0)
    d1 = dt.replace(tzinfo=LOCAL_TZ, fold=1)
    if d0.utcoffset() == d1.utcoffset():
        return d0.astimezone(UTC), False, False

    u0 = d0.astimezone(UTC)
    if u0.astimezone(LOCAL_TZ).replace(tzinfo=None) != dt:
        return u0, False, True  # gap: this local time never existed

    chosen = u0
    if fetched_at is not None:
        candidates = [u for u in (u0, d1.astimezone(UTC)) if u <= fetched_at]
        if candidates:
            chosen = candidates[-1]
    return chosen, True, False


# --------------------------------------------------------------------------- #
# Row cleaning
# --------------------------------------------------------------------------- #
def clean_fact_row(raw: dict, source: str, default_facility_id: str | None = None) -> dict:
    row = rename_row(raw)

    fetched = parse_utc(row.get("fetched_at"))
    ts = localize(row.get("observed_at"), fetched_at=fetched)
    if ts is None:
        row["observed_at"] = row["observed_at_local"] = None
        row["dq_ts_invalid"], row["dq_ts_ambiguous"], row["dq_ts_nonexistent"] = True, False, False
    else:
        utc_dt, ambiguous, nonexistent = ts
        row["observed_at"] = utc_dt.isoformat()
        row["observed_at_local"] = utc_dt.astimezone(LOCAL_TZ).isoformat()
        row["dq_ts_invalid"], row["dq_ts_ambiguous"], row["dq_ts_nonexistent"] = False, ambiguous, nonexistent

    row["fetched_at"] = fetched.isoformat() if fetched else None

    doc = localize(row.get("doctor_wait_observed_at"), fetched_at=fetched)
    row["doctor_wait_observed_at"] = doc[0].isoformat() if doc else None

    if row.get("facility_id") is None and default_facility_id is not None:
        row["facility_id"] = default_facility_id
    if row.get("facility_id") is not None:
        row["facility_id"] = str(row["facility_id"])

    for col in INT_COLUMNS:
        row[col] = _to_int(row.get(col))
    row["source"] = source

    for col in FACT_DROP:
        row.pop(col, None)
    ordered = {c: row.get(c) for c in FACT_COLUMNS}
    extras = {k: v for k, v in row.items() if k not in ordered}  # unexpected new raw columns are kept
    return {**ordered, **extras}


def clean_facility_row(raw: dict) -> dict:
    row = rename_row(raw)
    if row.get("facility_id") is not None:
        row["facility_id"] = str(row["facility_id"])
    for col in FLOAT_COLUMNS:
        row[col] = _to_float(row.get(col))
    ordered = {c: row.get(c) for c in FACILITY_COLUMNS}
    extras = {k: v for k, v in row.items() if k not in ordered}
    return {**ordered, **extras}


def dedupe(rows: list[dict]) -> list[dict]:
    """
    One row per (facility_id, observed_at); the last one wins. Rows with invalid keys are kept,
    minus exact duplicates (they would otherwise pile up when history versions are merged).
    """
    seen: dict[tuple, dict] = {}
    passthrough, passthrough_seen = [], set()
    for r in rows:
        if r["facility_id"] is None or r["observed_at"] is None:
            sig = json.dumps(r, sort_keys=True, ensure_ascii=False, default=str)
            if sig not in passthrough_seen:
                passthrough_seen.add(sig)
                passthrough.append(r)
        else:
            seen[(r["facility_id"], r["observed_at"])] = r
    out = list(seen.values()) + passthrough
    out.sort(key=lambda r: (str(r["facility_id"]), str(r["observed_at"])))
    return out


# --------------------------------------------------------------------------- #
# S3 I/O
# --------------------------------------------------------------------------- #
def _raw_key(*parts: str) -> str:
    return "/".join(p for p in (RAW_PREFIX, *parts) if p)


def _clean_key(*parts: str) -> str:
    return "/".join(p for p in (CLEAN_PREFIX, *parts) if p)


def _ext() -> str:
    return "parquet" if OUTPUT_FORMAT == "parquet" else "jsonl.gz"


def _read_jsonl_gz(key: str) -> list[dict]:
    body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    text = gzip.decompress(body).decode("utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def _read_json(key: str):
    return json.loads(s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read().decode("utf-8"))


def _read_rows(key: str) -> list[dict] | None:
    """Read a clean-layer file written by _write_rows; None if it does not exist."""
    try:
        body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    except s3.exceptions.NoSuchKey:
        return None
    if OUTPUT_FORMAT == "parquet":
        import pyarrow.parquet as pq

        return pq.read_table(io.BytesIO(body)).to_pylist()
    text = gzip.decompress(body).decode("utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def _write_rows(key: str, rows: list[dict]) -> None:
    if OUTPUT_FORMAT == "parquet":
        import pyarrow as pa  # provided by the AWS SDK for pandas layer
        import pyarrow.parquet as pq

        buf = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(rows), buf, compression="snappy")
        s3.put_object(Bucket=S3_BUCKET, Key=key, Body=buf.getvalue(), ContentType="application/octet-stream")
        return

    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        for r in rows:
            gz.write((json.dumps(r, ensure_ascii=False) + "\n").encode("utf-8"))
    s3.put_object(
        Bucket=S3_BUCKET, Key=key, Body=buf.getvalue(),
        ContentType="application/x-ndjson", ContentEncoding="gzip",
    )


_HISTORY_RE = re.compile(r"facility_id=([^/]+)/history(?:-([^/]+))?\.jsonl\.gz$")


def _list_history_versions() -> dict[str, list[str]]:
    """facility_id -> raw history keys sorted oldest -> newest (legacy history.jsonl.gz first)."""
    found: dict[str, list[tuple[str, str]]] = {}
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=_raw_key("history") + "/"):
        for obj in page.get("Contents", []):
            m = _HISTORY_RE.search(obj["Key"])
            if m:
                found.setdefault(m.group(1), []).append((m.group(2) or "", obj["Key"]))
    return {fid: [k for _, k in sorted(versions)] for fid, versions in found.items()}


def history_day_key(day: str | None) -> str:
    """Clean history file of one UTC day ("YYYY-MM-DD"); None = rows whose timestamp is unusable."""
    if day is None:
        return _clean_key("er_hourly_history_invalid_ts", f"history.{_ext()}")
    y, m, d = day.split("-")
    return _clean_key("er_hourly_history", f"year={y}", f"month={m}", f"day={d}", f"history.{_ext()}")


def _history_days_exist() -> bool:
    resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=_clean_key("er_hourly_history", "year="), MaxKeys=1)
    return resp.get("KeyCount", 0) > 0


def _merge_day(day: str | None, rows: list[dict], existing_wins: bool) -> int:
    key = history_day_key(day)
    existing = _read_rows(key) or []
    # dedupe keeps the LAST row per (facility_id, observed_at)
    _write_rows(key, dedupe(rows + existing if existing_wins else existing + rows))
    return len(rows)


def merge_into_history_days(rows: list[dict], existing_wins: bool = False) -> tuple[int, list[str], int]:
    """
    Merge clean history rows into the daily files (UTC date of observed_at). Only the days present
    in `rows` are read and rewritten; no existing row is ever removed. Within `rows`, later rows win.
    existing_wins=False: `rows` win over what is already stored (API refresh).
    existing_wins=True:  stored rows win (one-off backfill must not overwrite API data).
    Returns (days written, days failed, rows applied).
    """
    by_day: dict[str | None, list[dict]] = {}
    for r in rows:
        by_day.setdefault(r["observed_at"][:10] if r.get("observed_at") else None, []).append(r)

    written, failed, applied = 0, [], 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(_merge_day, d, day_rows, existing_wins): d for d, day_rows in by_day.items()}
        for fut in as_completed(futures):
            day = futures[fut]
            try:
                applied += fut.result()
                written += 1
            except Exception as e:  # keep going on per-day failures
                log.error("History day %s failed: %s", day or "invalid_ts", e)
                failed.append(day or "invalid_ts")
    return written, sorted(failed), applied


# --------------------------------------------------------------------------- #
# Jobs
# --------------------------------------------------------------------------- #
def clean_facilities() -> int:
    raw = _read_json(_raw_key("facilities", "facilities.json"))
    rows = [clean_facility_row(r) for r in raw]
    _write_rows(_clean_key("facilities", f"facilities.{_ext()}"), rows)
    return len(rows)


def clean_now(fetched_at: datetime, missing_ok: bool = False) -> int | None:
    key = _raw_key(
        "now", f"year={fetched_at:%Y}", f"month={fetched_at:%m}", f"day={fetched_at:%d}",
        f"hour={fetched_at:%H}", "now.jsonl.gz",
    )
    try:
        raw = _read_jsonl_gz(key)
    except s3.exceptions.NoSuchKey:
        if not missing_ok:
            raise
        log.warning("No raw now file at %s (manual run, skipped)", key)
        return None
    rows = dedupe([clean_fact_row(r, "now") for r in raw])
    out_key = _clean_key(
        "er_hourly_now", f"year={fetched_at:%Y}", f"month={fetched_at:%m}", f"day={fetched_at:%d}",
        f"hour={fetched_at:%H}", f"now.{_ext()}",
    )
    _write_rows(out_key, rows)
    return len(rows)


def _clean_raw_history(facility_id: str, raw_keys: list[str]) -> list[dict]:
    rows = []
    for key in raw_keys:  # oldest -> newest, so newer versions win in dedupe
        rows.extend(clean_fact_row(r, "history", default_facility_id=facility_id) for r in _read_jsonl_gz(key))
    return rows


def clean_history(full: bool = False) -> dict:
    # No daily file yet (first run) or forced: apply every raw version; otherwise only the newest.
    full = full or not _history_days_exist()
    versions = _list_history_versions()
    rows, ok, failed = [], 0, []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {
            pool.submit(_clean_raw_history, fid, keys if full else keys[-1:]): fid
            for fid, keys in versions.items()
        }
        for fut in as_completed(futures):
            fid = futures[fut]
            try:
                rows.extend(fut.result())  # facilities never share keys, so their order is irrelevant
                ok += 1
            except Exception as e:  # keep going on per-facility failures
                log.error("History cleaning failed for %s: %s", fid, e)
                failed.append(fid)
    days, days_failed, applied = merge_into_history_days(rows)
    return {
        "history_full": full,
        "history_ok": ok,
        "history_failed": failed,
        "history_rows": applied,
        "history_days_written": days,
        "history_days_failed": days_failed,
    }


def lambda_handler(event, context):
    if not S3_BUCKET:
        raise RuntimeError("S3_BUCKET env var is required")
    event = event or {}

    # Lambda destination wraps the ingestion result in "responsePayload"
    summary = event.get("responsePayload") or event
    given_fetched_at = parse_utc(summary.get("fetched_at"))
    fetched_at = given_fetched_at or datetime.now(UTC)
    ingestion_history_ok = int(summary.get("history_ok") or 0)
    force_history = FORCE_HISTORY or bool(event.get("force_history"))
    do_history = force_history or ingestion_history_ok > 0

    result: dict = {"fetched_at": fetched_at.isoformat(), "output_format": OUTPUT_FORMAT}
    result["facilities"] = clean_facilities()
    now_rows = clean_now(fetched_at, missing_ok=given_fetched_at is None)
    if now_rows is None:
        result["now_skipped"] = True
    else:
        result["now_rows"] = now_rows

    if do_history:
        result.update(clean_history(full=force_history))
    else:
        result["history_skipped"] = True

    log.info(json.dumps(result))
    return result


if __name__ == "__main__":
    print(lambda_handler({}, None))

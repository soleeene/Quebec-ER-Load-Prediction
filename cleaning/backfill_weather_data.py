"""
Lambda: backfill hourly weather snapshots (raw + clean) for every missing hour since BACKFILL_START.

Goal: backfilled files look exactly like the ones written live by get-weather-data.py and cleaned by
clean-weather-data.py (same keys, same JSON layout, same 72-hour window, same cleaning code).

How a live snapshot is reproduced
  get-weather-data.py calls the Forecast API with past_days=1, forecast_days=2, timezone=America/Toronto.
  The response covers local 00:00 of yesterday -> 23:00 of tomorrow (72 hours), all expressed with the
  single UTC offset in effect at request time (Open-Meteo does not switch offsets inside one response).
  For a missing snapshot hour S (UTC) the backfill rebuilds that same window from the Previous Runs API:
    - hours <= S          -> "_previous_day0" value (current model run, what the live API showed as past)
    - hours  > S          -> value predicted N days before the valid time, N = ceil((hour - S) / 24 h),
                             i.e. the most recent forecast that already existed at time S
                             (so hours up to 24 h ahead use _previous_day1, 24-48 h ahead use _previous_day2)
    - if that value is null (e.g. not yet available) the next more recent run is used (N-1 ... 0).

Rerunnable: every run lists what already exists in S3 and only processes what is missing.
  - raw file missing                       -> fetch, write raw, then clean it
  - raw exists but clean + quarantine miss -> clean it only
  Existing keys are never overwritten (raw writes use S3 conditional put "If-None-Match: *").
  When the Lambda is about to time out, it stops cleanly and tells you to run it again.

Backfilled raw files carry S3 object metadata (x-amz-meta-source = backfill). No extra files are written.

Deployment: put clean-weather-data.py (unchanged copy) in the same folder / zip as this file.
  Handler: backfill-weather-data.lambda_handler   Runtime: Python 3.12+   Timeout: 15 min recommended
  IAM: s3:ListBucket, s3:GetObject, s3:PutObject on the bucket(s).

Env vars shared with clean-weather-data.py (read by that module, same defaults):
  BUCKET or S3_BUCKET (required), CLEAN_BUCKET, S3_PREFIX, CLEAN_PREFIX, QUARANTINE_PREFIX,
  LOCAL_TZ, OUTPUT_FORMAT, MAX_WORKERS (also used here for parallel S3 writes)

Backfill env vars:
  BACKFILL_START           default "2026-08-10T00"  first snapshot hour (UTC), inclusive
  BACKFILL_END             default ""  last snapshot hour (UTC), inclusive.
                           Empty = latest hour already present in the raw layer.
                           Always capped at (current UTC hour - 1) so the live Lambda is never raced.
  API_TIMEZONE             default "America/Toronto"  must match `timezone` in get-weather-data.py
  PREVIOUS_RUNS_URL        default "https://previous-runs-api.open-meteo.com/v1/forecast"
  REQUEST_SLEEP_SECONDS    default "5"    minimum pause between two API requests
  REQUEST_TIMEOUT_SECONDS  default "90"
  REQUEST_RETRIES          default "2"    retries on network / 5xx errors (never on rate limit)
  FETCH_CHUNK_DAYS         default "14"   days of data per API request
  BATCH_SIZE               default "200"  (snapshot, city) items processed between time checks
  TIME_SAFETY_SECONDS      default "150"  stop when less than this remains before the Lambda timeout
  DRY_RUN                  default "false"  only report what is missing
  CLEAN_SCRIPT_FILE        default "clean-weather-data.py" (next to this file)

Event overrides (all optional): {"start": "2026-08-10T00", "end": "2026-11-20T23", "dry_run": true}
"""
from __future__ import annotations

import importlib.util
import json
import logging
import math
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from botocore.exceptions import ClientError, ParamValidationError

# --------------------------------------------------------------------------- #
# Config
# --------------------------------------------------------------------------- #
HERE = os.path.dirname(os.path.abspath(__file__))
CLEAN_SCRIPT_FILE = os.environ.get("CLEAN_SCRIPT_FILE", "clean-weather-data.py")
BACKFILL_START = os.environ.get("BACKFILL_START", "2026-08-10T00")
BACKFILL_END = os.environ.get("BACKFILL_END", "")
API_TIMEZONE = ZoneInfo(os.environ.get("API_TIMEZONE", "America/Toronto"))
API_TIMEZONE_NAME = os.environ.get("API_TIMEZONE", "America/Toronto")
PREVIOUS_RUNS_URL = os.environ.get("PREVIOUS_RUNS_URL", "https://previous-runs-api.open-meteo.com/v1/forecast")
REQUEST_SLEEP_SECONDS = float(os.environ.get("REQUEST_SLEEP_SECONDS", "5"))
REQUEST_TIMEOUT_SECONDS = float(os.environ.get("REQUEST_TIMEOUT_SECONDS", "90"))
REQUEST_RETRIES = int(os.environ.get("REQUEST_RETRIES", "2"))
FETCH_CHUNK_DAYS = max(3, int(os.environ.get("FETCH_CHUNK_DAYS", "14")))  # a window spans 3 days
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "200"))
TIME_SAFETY_SECONDS = float(os.environ.get("TIME_SAFETY_SECONDS", "150"))
DRY_RUN = os.environ.get("DRY_RUN", "false").lower() in ("1", "true", "yes")

# Must stay identical to get-weather-data.py
CITIES = {
    "montreal": (45.5017, -73.5673),
    "quebec_city": (46.8139, -71.2080),
}
HOURLY_VARS = [
    "temperature_2m",
    "precipitation",
    "snowfall",
    "windspeed_10m",
    "relative_humidity_2m",
    "weathercode",
]
PAST_DAYS, FORECAST_DAYS = 1, 2
MAX_PREVIOUS_DAY = 2  # a 48 h forecast horizon never needs more than _previous_day2

UTC = timezone.utc
HOUR = timedelta(hours=1)

log = logging.getLogger("backfill")
log.setLevel(logging.INFO)


def _load_clean_module():
    path = CLEAN_SCRIPT_FILE if os.path.isabs(CLEAN_SCRIPT_FILE) else os.path.join(HERE, CLEAN_SCRIPT_FILE)
    if not os.path.exists(path):
        raise RuntimeError(f"Cleaning script not found: {path} (copy clean-weather-data.py next to this file)")
    spec = importlib.util.spec_from_file_location("clean_weather_data", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


clean = _load_clean_module()
s3 = clean.s3


class RateLimited(Exception):
    """Open-Meteo refused the request because of its usage limits."""


class FetchError(Exception):
    """Open-Meteo request failed for another reason (after retries)."""


# --------------------------------------------------------------------------- #
# Time helpers
# --------------------------------------------------------------------------- #
def _parse_hour(value: str) -> datetime:
    """'2026-08-10', '2026-08-10T05', '2026-08-10T05:00' (UTC if naive) -> aware UTC, floored to the hour."""
    dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    dt = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    return dt.replace(minute=0, second=0, microsecond=0)


def _abbreviation(offset_seconds: int) -> str:
    """Open-Meteo style: 'GMT-4', 'GMT-5', 'GMT'."""
    if offset_seconds == 0:
        return "GMT"
    hours, rem = divmod(abs(offset_seconds), 3600)
    sign = "+" if offset_seconds > 0 else "-"
    return f"GMT{sign}{hours}" + (f":{rem // 60:02d}" if rem else "")


def snapshot_window(snapshot: datetime) -> tuple[int, list[datetime]]:
    """
    Reproduce the live request window for a run at `snapshot` (UTC):
    one fixed offset (the one in effect at that moment), local days [today - 1, today + 1].
    Returns (utc_offset_seconds, list of UTC hours in the window).
    """
    offset = snapshot.astimezone(API_TIMEZONE).utcoffset()
    local_today = (snapshot + offset).date()
    first_local = datetime.combine(local_today - timedelta(days=PAST_DAYS), datetime.min.time())
    n_hours = 24 * (PAST_DAYS + FORECAST_DAYS)
    first_utc = (first_local - offset).replace(tzinfo=UTC)
    return int(offset.total_seconds()), [first_utc + i * HOUR for i in range(n_hours)]


# --------------------------------------------------------------------------- #
# Open-Meteo Previous Runs API
# --------------------------------------------------------------------------- #
_last_request_at = 0.0


def _api_vars() -> list[str]:
    out = []
    for v in HOURLY_VARS:
        out.append(v)
        out += [f"{v}_previous_day{n}" for n in range(1, MAX_PREVIOUS_DAY + 1)]
    return out


def _rate_limit_banner(reason: str) -> None:
    line = "!" * 78
    log.error(line)
    log.error("OPEN-METEO RATE LIMIT REACHED - the API rejected the request.")
    log.error("Reason from API: %s", reason)
    log.error("Nothing more is fetched in this run. Wait about 1 hour, then run the backfill again:")
    log.error("it will continue where it stopped (existing files are detected and skipped).")
    log.error(line)


def _http_get_json(url: str) -> dict:
    global _last_request_at
    for attempt in range(REQUEST_RETRIES + 1):
        wait = REQUEST_SLEEP_SECONDS - (time.monotonic() - _last_request_at)
        if wait > 0:
            time.sleep(wait)
        _last_request_at = time.monotonic()
        try:
            with urllib.request.urlopen(url, timeout=REQUEST_TIMEOUT_SECONDS) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")
            try:
                reason = json.loads(body).get("reason", body)
            except ValueError:
                reason = body
            if e.code == 429 or "limit exceeded" in str(reason).lower():
                _rate_limit_banner(f"HTTP {e.code}: {reason}")
                raise RateLimited(f"HTTP {e.code}: {reason}")
            if e.code < 500 or attempt == REQUEST_RETRIES:
                raise FetchError(f"HTTP {e.code}: {reason}")
            log.warning("HTTP %s from Open-Meteo (%s), retry %d/%d", e.code, reason, attempt + 1, REQUEST_RETRIES)
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            if attempt == REQUEST_RETRIES:
                raise FetchError(f"Network error: {e}")
            log.warning("Network error (%s), retry %d/%d", e, attempt + 1, REQUEST_RETRIES)
        time.sleep(REQUEST_SLEEP_SECONDS * (2 ** attempt))
    raise FetchError("unreachable")


class WeatherCache:
    """Per-city hourly values from the Previous Runs API, fetched lazily in fixed date chunks (UTC)."""

    def __init__(self, anchor: date, max_date: date):
        self.anchor, self.max_date = anchor, max_date
        self.loaded: set[tuple[str, int]] = set()
        self.values: dict[str, dict[datetime, dict[str, list]]] = {c: {} for c in CITIES}
        self.meta: dict[str, dict] = {}
        self.requests = 0

    def _chunk(self, d: date) -> int:
        return (d - self.anchor).days // FETCH_CHUNK_DAYS

    def needed_chunks(self, city: str, hours: list[datetime]) -> set[tuple[str, int]]:
        return {(city, self._chunk(hours[0].date())), (city, self._chunk(hours[-1].date()))} - self.loaded

    def fetch(self, city: str, idx: int) -> None:
        start = self.anchor + timedelta(days=idx * FETCH_CHUNK_DAYS)
        end = min(start + timedelta(days=FETCH_CHUNK_DAYS - 1), self.max_date)
        lat, lon = CITIES[city]
        params = {
            "latitude": lat,
            "longitude": lon,
            "hourly": ",".join(_api_vars()),
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "timezone": "GMT",
        }
        log.info("Fetching %s %s -> %s", city, start, end)
        data = _http_get_json(PREVIOUS_RUNS_URL + "?" + urllib.parse.urlencode(params))
        self.requests += 1
        hourly = data.get("hourly") or {}
        times = hourly.get("time") or []
        missing = [v for v in _api_vars() if v not in hourly]
        if not times or missing:
            raise FetchError(f"Unexpected API response for {city} {start}..{end}: missing {missing or 'time'}")

        store = self.values[city]
        for i, t in enumerate(times):
            ts = datetime.fromisoformat(t).replace(tzinfo=UTC)
            store[ts] = {
                v: [hourly[v][i]] + [hourly[f"{v}_previous_day{n}"][i] for n in range(1, MAX_PREVIOUS_DAY + 1)]
                for v in HOURLY_VARS
            }
        self.meta.setdefault(city, {
            "latitude": data.get("latitude"),
            "longitude": data.get("longitude"),
            "elevation": data.get("elevation"),
            "generationtime_ms": data.get("generationtime_ms"),
            "hourly_units": {"time": "iso8601", **{v: data.get("hourly_units", {}).get(v) for v in HOURLY_VARS}},
        })
        self.loaded.add((city, idx))

    def value(self, city: str, ts: datetime, var: str, n: int):
        entry = self.values[city].get(ts)
        if entry is None:
            raise FetchError(f"No API data for {city} at {ts.isoformat()}")
        for k in range(n, -1, -1):  # requested lead time first, then more recent runs
            if entry[var][k] is not None:
                return entry[var][k]
        return None


def build_raw_snapshot(cache: WeatherCache, city: str, snapshot: datetime) -> dict:
    """Raw JSON with the same structure and key order as the live Forecast API response."""
    offset_s, hours = snapshot_window(snapshot)
    offset = timedelta(seconds=offset_s)
    hourly = {"time": [(t + offset).strftime("%Y-%m-%dT%H:%M") for t in hours]}
    for var in HOURLY_VARS:
        col = []
        for t in hours:
            n = 0 if t <= snapshot else min(math.ceil((t - snapshot) / timedelta(days=1)), MAX_PREVIOUS_DAY)
            col.append(cache.value(city, t, var, n))
        hourly[var] = col

    meta = cache.meta[city]
    return {
        "latitude": meta["latitude"],
        "longitude": meta["longitude"],
        "generationtime_ms": meta["generationtime_ms"],
        "utc_offset_seconds": offset_s,
        "timezone": API_TIMEZONE_NAME,
        "timezone_abbreviation": _abbreviation(offset_s),
        "elevation": meta["elevation"],
        "hourly_units": meta["hourly_units"],
        "hourly": hourly,
    }


# --------------------------------------------------------------------------- #
# S3 inventory
# --------------------------------------------------------------------------- #
def _list(bucket: str, prefix: str) -> set[str]:
    keys = set()
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix + "/"):
        keys.update(o["Key"] for o in page.get("Contents", []))
    return keys


def _raw_key(snapshot: datetime, city: str) -> str:
    return f"{clean.RAW_PREFIX}/date={snapshot:%Y-%m-%d}/hour={snapshot:%H}/weather_{city}.json"


def _quarantine_key(snapshot: datetime, city: str) -> str:
    return f"{clean.QUARANTINE_PREFIX}/date={snapshot:%Y-%m-%d}/hour={snapshot:%H}/weather_{city}.json"


def find_pending(start: datetime, end_override: datetime | None) -> tuple[datetime, datetime, list[tuple]]:
    raw = _list(clean.S3_BUCKET, clean.RAW_PREFIX)
    cleaned = _list(clean.CLEAN_BUCKET, clean.CLEAN_PREFIX)
    quarantined = _list(clean.CLEAN_BUCKET, clean.QUARANTINE_PREFIX)

    existing_hours = []
    for k in raw:
        m = clean.KEY_RE.match(k)
        if m:
            existing_hours.append(datetime.strptime(f"{m['date']} {m['hour']}", "%Y-%m-%d %H").replace(tzinfo=UTC))

    last_allowed = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - HOUR
    end = end_override or (max(existing_hours) if existing_hours else last_allowed)
    end = min(end, last_allowed)

    pending = []  # (snapshot, city, action)  action: "fetch" (raw + clean) | "clean"
    s = start
    while s <= end:
        for city in CITIES:
            rk = _raw_key(s, city)
            if rk not in raw:
                pending.append((s, city, "fetch"))
            elif (clean._clean_key(f"{s:%Y-%m-%d}", f"{s:%H}", city) not in cleaned
                  and _quarantine_key(s, city) not in quarantined):
                pending.append((s, city, "clean"))
        s += HOUR
    return start, end, pending


# --------------------------------------------------------------------------- #
# Processing
# --------------------------------------------------------------------------- #
def process_item(cache: WeatherCache, snapshot: datetime, city: str, action: str) -> dict:
    key = _raw_key(snapshot, city)
    if action == "fetch":
        put_args = dict(
            Bucket=clean.S3_BUCKET,
            Key=key,
            Body=json.dumps(build_raw_snapshot(cache, city, snapshot)).encode("utf-8"),
            ContentType="application/json",
            Metadata={"source": "backfill", "backfilled-at": datetime.now(UTC).isoformat()},
        )
        try:
            # never overwrite a file written meanwhile (e.g. by the live Lambda)
            s3.put_object(**put_args, IfNoneMatch="*")
        except ParamValidationError:
            # boto3 older than 1.35 has no IfNoneMatch: the inventory already showed the key was missing
            s3.put_object(**put_args)
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("PreconditionFailed", "ConditionalRequestConflict"):
                return {"key": key, "status": "already_exists"}
            raise
    result = clean.process_key(key)
    result["raw_written"] = action == "fetch"
    return result


def _remaining_seconds(context) -> float:
    if context is None or not hasattr(context, "get_remaining_time_in_millis"):
        return float("inf")
    return context.get_remaining_time_in_millis() / 1000


def lambda_handler(event, context):
    if not clean.S3_BUCKET:
        raise RuntimeError("BUCKET (or S3_BUCKET) env var is required")
    event = event or {}
    dry_run = bool(event.get("dry_run", DRY_RUN))
    start = _parse_hour(event.get("start") or BACKFILL_START)
    end_value = event.get("end") or BACKFILL_END
    end_override = _parse_hour(end_value) if end_value else None

    start, end, pending = find_pending(start, end_override)
    summary = {
        "status": "complete",
        "range_utc": [start.isoformat(), end.isoformat()],
        "pending_at_start": len(pending),
        "pending_fetch": sum(a == "fetch" for _, _, a in pending),
        "pending_clean_only": sum(a == "clean" for _, _, a in pending),
        "raw_written": 0, "cleaned_ok": 0, "quarantined": 0, "already_exists": 0,
        "api_requests": 0, "failed": [], "remaining": len(pending), "message": "",
    }
    log.info("Backfill range %s -> %s: %d item(s) pending (%d to fetch, %d to clean only)",
             start, end, len(pending), summary["pending_fetch"], summary["pending_clean_only"])

    if dry_run:
        summary["status"] = "dry_run"
        summary["first_pending"] = [f"{s:%Y-%m-%dT%H} {c} {a}" for s, c, a in pending[:10]]
        summary["last_pending"] = [f"{s:%Y-%m-%dT%H} {c} {a}" for s, c, a in pending[-10:]]
        summary["message"] = "Dry run: nothing fetched or written."
        log.info(json.dumps(summary))
        return summary

    if not pending:
        summary["message"] = "Nothing to backfill: every hour in the range already exists."
        log.info(json.dumps(summary))
        return summary

    windows = {s: snapshot_window(s)[1] for s, _, a in pending if a == "fetch"}
    anchor = start.date() - timedelta(days=2)
    max_date = max((w[-1].date() for w in windows.values()), default=end.date())
    cache = WeatherCache(anchor, max_date)

    done = 0
    try:
        for b in range(0, len(pending), BATCH_SIZE):
            if _remaining_seconds(context) < TIME_SAFETY_SECONDS:
                summary["status"] = "incomplete_time_limit"
                break
            batch = pending[b:b + BATCH_SIZE]

            needed = set()
            for s, city, action in batch:
                if action == "fetch":
                    needed |= cache.needed_chunks(city, windows[s])
            for city, idx in sorted(needed):
                if _remaining_seconds(context) < TIME_SAFETY_SECONDS + REQUEST_TIMEOUT_SECONDS:
                    summary["status"] = "incomplete_time_limit"
                    break
                cache.fetch(city, idx)
            if summary["status"] != "complete":
                break

            with ThreadPoolExecutor(max_workers=clean.MAX_WORKERS) as pool:
                futures = {pool.submit(process_item, cache, s, c, a): (s, c) for s, c, a in batch}
                for fut in as_completed(futures):
                    s, c = futures[fut]
                    try:
                        r = fut.result()
                    except Exception as e:  # S3 / unexpected: keep going, report at the end
                        log.error("Failed %s %s: %s", s.isoformat(), c, e)
                        summary["failed"].append(f"{s:%Y-%m-%dT%H} {c}: {e}")
                        continue
                    summary["raw_written"] += bool(r.get("raw_written")) and r["status"] != "already_exists"
                    summary["cleaned_ok"] += r["status"] == "ok"
                    summary["quarantined"] += r["status"] == "quarantined"
                    summary["already_exists"] += r["status"] == "already_exists"
            done += len(batch)
            log.info("Progress: %d / %d item(s) processed", done, len(pending))

    except RateLimited as e:
        summary["status"] = "rate_limited"
        summary["message"] = (f"OPEN-METEO RATE LIMIT: {str(e).rstrip('.')}. Wait about 1 hour, then run the backfill again; "
                              f"it resumes where it stopped.")
    except FetchError as e:
        summary["status"] = "fetch_error"
        summary["message"] = f"Open-Meteo request failed: {e}. Run again later; it resumes where it stopped."
        log.error(summary["message"])

    summary["api_requests"] = cache.requests
    summary["remaining"] = len(pending) - done + len(summary["failed"])
    if summary["status"] == "incomplete_time_limit":
        summary["message"] = "Stopped before the Lambda timeout. Run the backfill again to continue."
    elif summary["status"] == "complete":
        summary["message"] = ("Backfill complete." if not summary["failed"]
                              else f"{len(summary['failed'])} item(s) failed; run again to retry them.")
    summary["failed"] = summary["failed"][:50]

    log.info(json.dumps(summary))
    log.info("=== BACKFILL %s: %s ===", summary["status"].upper(), summary["message"])
    return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(lambda_handler({}, None), indent=2))

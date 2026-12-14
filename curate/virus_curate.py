"""
AWS Lambda: build the curated INSPQ virus tables and the date dimension.

Reads the clean layer and writes three JSON Lines files (one object per
line, same format as the ED and weather tables):

    curated/virus/virus_weekly.jsonl
        Québec-wide weekly history (previous + current season), taken from
        the NEWEST weekly report, so revised values are used.
    curated/virus/virus_regional.jsonl
        All weekly regional snapshots (18 health regions) stacked together.
    curated/calendar/dim_date.jsonl
        One row per day with weekday, weekend, Québec holiday and the
        surveillance week the day belongs to.

Join keys shared with the other tables:
    region_code      "06" (same as the ED facility directory)
    week_end_date    Saturday ending the surveillance week (local date)
    date             local calendar date (YYYY-MM-DD)

Every virus row also gets available_from_date: the Wednesday the report was
published (4 days after week_end_date). For forecasting, only use virus rows
with available_from_date <= the forecast date (no data leakage).

Week dates are assigned by position in INSPQ's weekly table, counting back
from the newest report's week (whose date is known). Note: INSPQ lists 52
weeks for the 2025-2026 season while the standard calendar has a week 53 in
2025, so the dates of the 2025 weeks (Aug-Dec 2025) may be off by one week.
All weeks from January 2026 onwards, i.e. the whole study period, are exact.

The whole output is rebuilt on every run (small files), so re-runs are safe.

Environment variables:
    BUCKET      S3 bucket name (required)
    DATE_START  First day of dim_date (default 2026-08-01)
    DATE_END    Last day of dim_date (default 2027-01-31)
"""
import csv
import io
import json
import logging
import os
import re
from datetime import date, timedelta

logger = logging.getLogger()
logger.setLevel(logging.INFO)

WEEKLY_PREFIX = "clean/inspq/weekly/"
REGIONAL_PREFIX = "clean/inspq/regional/"
HOLIDAYS_KEY = "clean/holidays/holidays_qc.csv"
OUT_WEEKLY = "curated/virus/virus_weekly.jsonl"
OUT_REGIONAL = "curated/virus/virus_regional.jsonl"
OUT_DIM_DATE = "curated/calendar/dim_date.jsonl"
PUBLICATION_LAG_DAYS = 4  # Saturday week end -> Wednesday publication

FRENCH_MONTHS = {
    "janvier": 1, "février": 2, "fevrier": 2, "mars": 3, "avril": 4,
    "mai": 5, "juin": 6, "juillet": 7, "août": 8, "aout": 8,
    "septembre": 9, "octobre": 10, "novembre": 11, "décembre": 12,
    "decembre": 12,
}


class DataCheckError(Exception):
    """Raised when the clean data does not look as expected."""


# ----------------------------------------------------------------------------
# Date helpers
# ----------------------------------------------------------------------------
def parse_french_date(text):
    """'28 novembre 2026' -> date(2026, 11, 28)."""
    match = re.match(r"\s*(\d{1,2})\s+(\S+)\s+(\d{4})\s*$", text or "")
    if not match or match.group(2).lower() not in FRENCH_MONTHS:
        raise DataCheckError(f"Cannot read date: {text!r}")
    return date(int(match.group(3)), FRENCH_MONTHS[match.group(2).lower()],
                int(match.group(1)))


def standard_week_end(year, week):
    """Saturday ending surveillance week `week` of `year` (Sunday-Saturday
    weeks; week 1 contains the year's first Wednesday)."""
    jan1 = date(year, 1, 1)
    first_wednesday = jan1 + timedelta(days=(2 - jan1.weekday()) % 7)
    week1_start = first_wednesday - timedelta(days=3)
    return week1_start + timedelta(weeks=week - 1, days=6)


def week_dates(week_end):
    """Common date columns for a week ending on `week_end`."""
    return {
        "week_start_date": (week_end - timedelta(days=6)).isoformat(),
        "week_end_date": week_end.isoformat(),
        "available_from_date": (
            week_end + timedelta(days=PUBLICATION_LAG_DAYS)).isoformat(),
    }


def pct(positives, tests):
    """Percent positive, 2 decimals; None when there were no tests."""
    if not tests:
        return None
    return round(100 * positives / tests, 2)


# ----------------------------------------------------------------------------
# S3 helpers
# ----------------------------------------------------------------------------
def list_keys(s3, bucket, prefix, suffix):
    """All keys under `prefix` ending with `suffix`."""
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        keys += [o["Key"] for o in page.get("Contents", [])
                 if o["Key"].endswith(suffix)]
    return keys


def read_csv(s3, bucket, key):
    """Read a CSV object into a list of dicts."""
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    return list(csv.DictReader(io.StringIO(body.decode("utf-8"))))


def write_jsonl(s3, bucket, key, rows):
    """Write rows as JSON Lines."""
    body = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n"
    s3.put_object(Bucket=bucket, Key=key, Body=body.encode("utf-8"),
                  ContentType="application/x-ndjson")


def report_id_of(key):
    """'clean/inspq/weekly/report=2026-47/weekly.csv' -> '2026-47'."""
    match = re.search(r"report=(\d{4}-\d{2})/", key)
    return match.group(1) if match else None


# ----------------------------------------------------------------------------
# Builders (pure functions)
# ----------------------------------------------------------------------------
def season_order(row):
    """Sort key: season, then weeks 35..53 before 1..34."""
    week = int(row["week"])
    return row["season"], week + (100 if week < 35 else 0)


def build_virus_weekly(weekly_rows, report_id, report_week_end):
    """Add dates to the newest weekly table.

    Dates are assigned by position: the current season's last row is the
    report week; each earlier row is one week earlier, continuing into the
    previous season.
    """
    seasons = sorted({r["season"] for r in weekly_rows})
    viruses = sorted({r["virus"] for r in weekly_rows})
    # Ordered list of (season, week) shared by all viruses
    first_virus = [r for r in weekly_rows if r["virus"] == viruses[0]]
    timeline = [(r["season"], int(r["week"]))
                for r in sorted(first_virus, key=season_order)]
    if len(set(timeline)) != len(timeline):
        raise DataCheckError("Duplicate season/week rows in weekly table")

    report_week = int(report_id.split("-")[1])
    if timeline[-1] != (seasons[-1], report_week):
        raise DataCheckError(
            f"Newest week {timeline[-1]} is not report week {report_id}")
    end_of = {sw: report_week_end - timedelta(weeks=len(timeline) - 1 - i)
              for i, sw in enumerate(timeline)}

    out = []
    for r in sorted(weekly_rows, key=lambda r: (season_order(r), r["virus"])):
        key = (r["season"], int(r["week"]))
        if key not in end_of:
            raise DataCheckError(f"Week {key} missing for {viruses[0]}")
        week_end = end_of[key]
        tests, positives = int(r["tests"]), int(r["positives"])
        out.append({
            "season": r["season"],
            "surveillance_week": int(r["week"]),
            **week_dates(week_end),
            "virus": r["virus"],
            "tests": tests,
            "positives": positives,
            "pct_positive": pct(positives, tests),
            "source_report": r["source_report"],
        })
    return out


def build_virus_regional(regional_rows):
    """Stack regional snapshots and add dates and % positive."""
    out = []
    for r in regional_rows:
        week_end = parse_french_date(r["week_ending_fr"])
        expected = standard_week_end(int(r["report_year"]),
                                     int(r["report_week"]))
        if week_end != expected:
            raise DataCheckError(
                f"Report {r['report_year']}-{r['report_week']} ends "
                f"{week_end}, expected {expected}")
        tests = int(r["tests"]) if r["tests"] else None
        positives = int(r["positives"]) if r["positives"] else None
        out.append({
            "surveillance_year": int(r["report_year"]),
            "surveillance_week": int(r["report_week"]),
            **week_dates(week_end),
            "region_code": r["rss_code"].zfill(2),
            "region_name": r["rss_name"],
            "virus": r["virus"],
            "tests": tests,
            "positives": positives,
            "pct_positive": pct(positives, tests) if tests else None,
            "source_report":
                f"{r['report_year']}-{int(r['report_week']):02d}",
        })
    out.sort(key=lambda r: (r["week_end_date"], r["region_code"],
                            r["virus"]))
    return out


def build_dim_date(start, end, holidays):
    """One row per day from start to end (inclusive)."""
    names = {h["date"]: h["name"] for h in holidays}
    rows, day = [], start
    while day <= end:
        week_end = day + timedelta(days=(5 - day.weekday()) % 7)
        rows.append({
            "date": day.isoformat(),
            "year": day.year,
            "month": day.month,
            "day": day.day,
            "weekday": day.strftime("%A"),
            "weekday_num": day.isoweekday(),  # Monday=1 ... Sunday=7
            "is_weekend": day.weekday() >= 5,
            "is_holiday": day.isoformat() in names,
            "holiday_name": names.get(day.isoformat()),
            "week_end_date": week_end.isoformat(),
        })
        day += timedelta(days=1)
    return rows


# ----------------------------------------------------------------------------
# Lambda
# ----------------------------------------------------------------------------
def curate(s3, bucket, date_start, date_end):
    """Build and write the three curated tables. Returns a summary."""
    weekly_keys = sorted(list_keys(s3, bucket, WEEKLY_PREFIX, ".csv"),
                         key=report_id_of)
    if not weekly_keys:
        raise DataCheckError(f"No files under {WEEKLY_PREFIX}")
    newest_key = weekly_keys[-1]
    report_id = report_id_of(newest_key)
    year, week = (int(x) for x in report_id.split("-"))

    regional = []
    for key in list_keys(s3, bucket, REGIONAL_PREFIX, ".csv"):
        regional += read_csv(s3, bucket, key)
    regional_out = build_virus_regional(regional)

    weekly_out = build_virus_weekly(read_csv(s3, bucket, newest_key),
                                    report_id, standard_week_end(year, week))
    holidays = read_csv(s3, bucket, HOLIDAYS_KEY)
    dim_date = build_dim_date(date_start, date_end, holidays)

    write_jsonl(s3, bucket, OUT_WEEKLY, weekly_out)
    write_jsonl(s3, bucket, OUT_REGIONAL, regional_out)
    write_jsonl(s3, bucket, OUT_DIM_DATE, dim_date)
    summary = {
        "weekly_from_report": report_id,
        "virus_weekly_rows": len(weekly_out),
        "virus_regional_rows": len(regional_out),
        "regional_weeks": len({r["week_end_date"] for r in regional_out}),
        "dim_date_days": len(dim_date),
        "holidays_in_range": sum(d["is_holiday"] for d in dim_date),
    }
    logger.info("%s", summary)
    return summary


def lambda_handler(event, context):
    """Entry point (after inspq-transform, or manually with {})."""
    import boto3  # imported here so the logic can be tested without boto3

    return curate(
        boto3.client("s3"), os.environ["BUCKET"],
        date.fromisoformat(os.environ.get("DATE_START", "2026-08-01")),
        date.fromisoformat(os.environ.get("DATE_END", "2027-01-31")),
    )
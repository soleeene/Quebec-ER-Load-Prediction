"""
AWS Lambda: clean the raw Nager.Date holiday files (transformation step).

Reads every raw/holidays/year=<YYYY>/holidays_CA.json written by the
holidays-download function and writes one clean table:
    clean/holidays/holidays_qc.csv

Cleaning steps:
    1. Keep holidays that apply in Québec: national ones ("global": true)
       and those listed for Québec ("CA-QC" in "counties"), except federal-
       only days that are not general holidays in Québec (NOT_IN_QUEBEC).
    2. Keep only the useful columns and flatten lists to text.
    3. Validate dates (YYYY-MM-DD) and keep one row per date: when two
       holidays fall on the same day (Victoria Day / National Patriots'
       Day), the Québec-specific one is kept.
    4. Sort by date.

Run manually after holidays-download (no schedule needed).

Environment variables:
    BUCKET  S3 bucket name (required)
"""
import csv
import io
import json
import logging
import os
from datetime import date

logger = logging.getLogger()
logger.setLevel(logging.INFO)

RAW_PREFIX = "raw/holidays/"
CLEAN_KEY = "clean/holidays/holidays_qc.csv"
# Listed as national by Nager.Date, but not a general holiday in Québec
# (federally regulated workplaces only).
NOT_IN_QUEBEC = {"National Day for Truth and Reconciliation"}

CLEAN_FIELDS = ["date", "year", "weekday", "name", "local_name", "scope",
                "types"]


def applies_in_quebec(holiday):
    """True for national holidays and holidays listed for Québec (CA-QC)."""
    if holiday.get("name") in NOT_IN_QUEBEC:
        return False
    return bool(holiday.get("global")) or "CA-QC" in (
        holiday.get("counties") or [])


def clean_holidays(holidays):
    """Filter, validate, deduplicate and flatten a list of raw holidays."""
    by_date = {}
    for h in holidays:
        if not applies_in_quebec(h):
            continue
        day = date.fromisoformat(h["date"])  # raises if the date is invalid
        current = by_date.get(day)
        # One row per date; prefer the Québec-specific holiday
        if current is not None and (current["scope"] == "quebec"
                                    or h.get("global")):
            continue
        by_date[day] = {
            "date": day.isoformat(),
            "year": day.year,
            "weekday": day.strftime("%A"),
            "name": h["name"],
            "local_name": h.get("localName", ""),
            "scope": "national" if h.get("global") else "quebec",
            "types": "|".join(h.get("types") or []),
        }
    return [by_date[d] for d in sorted(by_date)]


def read_raw_holidays(s3, bucket):
    """Load and concatenate all raw holiday JSON files from S3."""
    holidays, files = [], 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=RAW_PREFIX):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".json"):
                body = s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"]
                holidays += json.loads(body.read())
                files += 1
    if files == 0:
        raise FileNotFoundError(f"No raw files under {RAW_PREFIX}")
    return holidays, files


def rows_to_csv(rows):
    """Serialize rows to CSV text."""
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=CLEAN_FIELDS)
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue()


def transform(s3, bucket):
    """Raw JSON files -> one clean CSV. Returns a short summary."""
    holidays, files = read_raw_holidays(s3, bucket)
    rows = clean_holidays(holidays)
    s3.put_object(Bucket=bucket, Key=CLEAN_KEY,
                  Body=rows_to_csv(rows).encode("utf-8"),
                  ContentType="text/csv")
    logger.info("%d files, %d holidays read, %d kept for Québec",
                files, len(holidays), len(rows))
    return {"raw_files": files, "holidays_read": len(holidays),
            "quebec_holidays": len(rows),
            "dates": [f"{r['date']} {r['name']}" for r in rows]}


def lambda_handler(event, context):
    """Entry point: run once manually with the test event {}."""
    import boto3  # imported here so the logic can be tested without boto3

    return transform(boto3.client("s3"), os.environ["BUCKET"])
"""
AWS Lambda: parse the raw INSPQ PDF reports into clean tables
(transformation step).

For every raw/inspq/report=<YYYY-WW>/<YYYY-WW>.pdf that has not been
processed yet, writes:
    clean/inspq/weekly/report=<YYYY-WW>/weekly.csv
        Québec-wide, every week of the previous and current season
        (Influenza A, Influenza B, RSV, SARS-CoV-2)
    clean/inspq/regional/report=<YYYY-WW>/regional.csv
        18 health regions (by region of residence), report week only

Reports already processed are skipped, so the function can be re-run
safely. If the PDF layout changes, the run fails with an error instead of
storing wrong data. Run it after inspq-download (schedule or manually).

Environment variables:
    BUCKET  S3 bucket name (required)

Dependencies: pdfplumber (Lambda layer); boto3 ships with the runtime.
"""
import csv
import io
import logging
import os
import re

import pdfplumber

logger = logging.getLogger()
logger.setLevel(logging.INFO)

RAW_PREFIX = "raw/inspq/"
WEEKLY_FIELDS = [
    "season",
    "week",
    "virus",
    "tests",
    "positives",
    "pct_positive",
    "source_report",
]
REGIONAL_FIELDS = [
    "report_year",
    "report_week",
    "week_ending_fr",
    "rss_code",
    "rss_name",
    "virus",
    "positives",
    "tests",
]


class LayoutChangedError(Exception):
    """Raised when the PDF no longer has the structure the parser expects."""


# ----------------------------------------------------------------------------
# Surveillance-week helpers (CDC/MMWR weeks: Sunday to Saturday)
# ----------------------------------------------------------------------------
def to_num(text):
    """Convert French-formatted numbers: '4 238' -> 4238, '0,3' -> 0.3."""
    if text is None:
        return None
    cleaned = re.sub(r"[\s \xa0]", "", text).replace(",", ".")
    if cleaned == "":
        return None
    return float(cleaned) if "." in cleaned else int(cleaned)


def read_report_week(pdf):
    """Read 'Semaine 26-38 se terminant le 26 septembre 2026' from page 1."""
    text = pdf.pages[0].extract_text() or ""
    match = re.search(
        r"Semaine\s+(\d{2})-(\d{1,2})\s+se terminant le\s+(.+?\d{4})", text
    )
    if not match:
        raise LayoutChangedError("Report week not found on page 1")
    return {
        "report_year": 2000 + int(match.group(1)),
        "report_week": int(match.group(2)),
        "week_ending_fr": match.group(3).strip(),
    }


def all_tables(pdf):
    """Yield every table found in the PDF."""
    for page in pdf.pages:
        yield from page.extract_tables()


def find_table(tables, predicate, description):
    """Return the first table matching `predicate`, else raise an error."""
    for table in tables:
        if table and predicate(table):
            return table
    raise LayoutChangedError(f"Table not found: {description}")


def header_text(table):
    """Join the first two rows of a table into one searchable string."""
    return " ".join(str(cell) for row in table[:2] for cell in row if cell)


def parse_weekly_table(table, viruses, source_report):
    """Parse a two-season weekly table (previous season | current season)."""
    starts = [
        i
        for i, cell in enumerate(table[1])
        if cell and cell.startswith("Semaine")
    ]
    seasons = [
        cell.replace("Saison ", "")
        for cell in table[0]
        if cell and cell.startswith("Saison")
    ]
    if len(starts) != 2 or len(seasons) != 2:
        raise LayoutChangedError(
            "Weekly table does not have two season blocks"
        )

    rows = []
    for season, start in zip(seasons, starts):
        for line in table[3:]:
            week = to_num(line[start])
            if week is None:  # current season is shorter than the previous one
                continue
            for v_idx, virus in enumerate(viruses):
                col = start + 1 + 3 * v_idx
                rows.append(
                    {
                        "season": season,
                        "week": week,
                        "virus": virus,
                        "tests": to_num(line[col]),
                        "positives": to_num(line[col + 1]),
                        "pct_positive": to_num(line[col + 2]),
                        "source_report": source_report,
                    }
                )
    return rows


def parse_regional_table(table, meta):
    """Parse 'positives / tests (pct %)' cells into region x virus rows."""
    viruses = ["RSV" if v == "VRS" else v for v in table[0][1:]]
    rows = []
    for line in table[1:]:
        region = re.match(r"(.+?)\s*\((\d{2})\)$", line[0] or "")
        if not region:  # skip Total, Inconnu, Hors-Québec
            continue
        for virus, cell in zip(viruses, line[1:]):
            counts = re.match(r"(\d+)\s*/\s*(\d+)", cell or "")
            rows.append(
                {
                    **meta,
                    "rss_code": region.group(2),
                    "rss_name": region.group(1).strip(),
                    "virus": virus,
                    "positives": int(counts.group(1)) if counts else None,
                    "tests": int(counts.group(2)) if counts else None,
                }
            )
    return rows


def parse_report(pdf_bytes):
    """Parse one INSPQ PDF into (report_id, weekly_rows, regional_rows)."""
    with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
        meta = read_report_week(pdf)
        tables = list(all_tables(pdf))  # extract once (slow step)
        report_id = f"{meta['report_year']}-{meta['report_week']:02d}"

        flu = find_table(
            tables,
            lambda t: "Influenza A" in header_text(t)
            and "Saison" in header_text(t),
            "weekly influenza",
        )
        rsv_cov = find_table(
            tables,
            lambda t: all(
                k in header_text(t) for k in ("VRS", "SARS-CoV-2", "Saison")
            ),
            "weekly RSV / SARS-CoV-2",
        )
        # Region-of-residence table = RSS table with a 'Hors-Québec' row
        residence = find_table(
            tables,
            lambda t: t[0][0] == "RSS"
            and any(r[0] and "Hors" in r[0] for r in t),
            "regional (region of residence)",
        )

        weekly = parse_weekly_table(
            flu, ["Influenza A", "Influenza B"], report_id
        )
        weekly += parse_weekly_table(rsv_cov, ["RSV", "SARS-CoV-2"], report_id)
        regional = parse_regional_table(residence, meta)

    if not weekly or len(regional) != 18 * 4:
        raise LayoutChangedError(
            f"Unexpected row counts: weekly={len(weekly)}, "
            f"regional={len(regional)}"
        )
    return report_id, weekly, regional


def rows_to_csv(rows, fieldnames):
    """Serialize a list of dicts to CSV text."""
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue()


# ----------------------------------------------------------------------------
# I/O: download and S3
# ----------------------------------------------------------------------------
def s3_key_exists(s3, bucket, key):
    """True if the object already exists in S3."""
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except s3.exceptions.ClientError as err:
        if err.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def clean_keys(report_id):
    """S3 keys of the two clean tables of a report."""
    return (f"clean/inspq/weekly/report={report_id}/weekly.csv",
            f"clean/inspq/regional/report={report_id}/regional.csv")


def raw_reports(s3, bucket):
    """Yield (report_id, key) for every raw PDF, oldest first."""
    found = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=RAW_PREFIX):
        for obj in page.get("Contents", []):
            match = re.search(r"report=(\d{4}-\d{2})/[^/]+\.pdf$",
                              obj["Key"])
            if match:
                found.append((match.group(1), obj["Key"]))
    return sorted(found)


def transform_report(s3, bucket, report_id, key):
    """Parse one raw PDF and write its two clean tables."""
    weekly_key, regional_key = clean_keys(report_id)
    if s3_key_exists(s3, bucket, regional_key):
        return "already processed"

    pdf_bytes = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    parsed_id, weekly, regional = parse_report(pdf_bytes)
    if parsed_id != report_id:
        raise LayoutChangedError(
            f"{key} contains report {parsed_id}, expected {report_id}")

    # Weekly first, regional last: regional marks the report as processed
    s3.put_object(Bucket=bucket, Key=weekly_key, ContentType="text/csv",
                  Body=rows_to_csv(weekly, WEEKLY_FIELDS).encode("utf-8"))
    s3.put_object(Bucket=bucket, Key=regional_key, ContentType="text/csv",
                  Body=rows_to_csv(regional, REGIONAL_FIELDS).encode("utf-8"))
    return f"processed ({len(weekly)} weekly rows, {len(regional)} regional)"


def transform_all(s3, bucket):
    """Process every raw report that has no clean tables yet."""
    results = {}
    for report_id, key in raw_reports(s3, bucket):
        results[report_id] = transform_report(s3, bucket, report_id, key)
        logger.info("%s: %s", report_id, results[report_id])
    if not results:
        logger.warning("No raw reports found under %s", RAW_PREFIX)
    return results


def lambda_handler(event, context):
    """Entry point (schedule, S3 upload trigger or manual test {})."""
    import boto3  # imported here so the parser can be tested without boto3

    return transform_all(boto3.client("s3"), os.environ["BUCKET"])
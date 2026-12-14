"""
Lambda: traffic curated layer (gold) -> traffic_hourly.

One row per emergency department per hour (UTC), for the EDs inside the
TomTom collection areas (Montreal, Quebec City). Reads:
    clean/ed-load/facilities/facilities.jsonl.gz
    clean/traffic/incidents/date=YYYY-MM-DD/hour=HH/incidents.jsonl.gz
    clean/traffic/flow/date=YYYY-MM-DD/hour=HH/flow.jsonl.gz
Writes:
    curated/traffic_hourly/date=YYYY-MM-DD/hour=HH/traffic_hourly.jsonl.gz

Incident counts use only incidents with keep_for_analysis = true
(accidents, jams, broken-down vehicles that are not long-term).
EDs outside the two areas get no rows, so after the join they are
null (no data), not 0. Hours without clean traffic data are skipped.

Invocation modes (event):
  - Success destination of traffic-clean:
        {"responsePayload": {"last_hours": [{"hour": "YYYY-MM-DDTHH"}, ...]}}
  - Backfill one day:  {"date": "2026-11-10"}
  - Empty event {}:    current UTC hour
Env var: BUCKET
Re-running an hour overwrites its file (idempotent).
"""
import gzip
import json
import math
import os
import re
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

BUCKET = os.environ["BUCKET"]
FACILITIES_KEY = "clean/ed-load/facilities/facilities.jsonl.gz"
CLEAN_PREFIX = "clean/traffic/"
OUT_PREFIX = "curated/traffic_hourly/"

# Same boxes as traffic_ingest.py: (min_lon, min_lat, max_lon, max_lat)
BBOXES = {
    "montreal": (-73.75, 45.40, -73.47, 45.70),
    "quebec_city": (-71.40, 46.73, -71.13, 46.90),
}
RADII_KM = (2, 5, 10)

# Flow points (same coordinates as traffic_ingest.py) and how to find their ED.
# Among name matches in the region, the facility closest to the point wins.
FLOW_POINTS = {
    "montreal_chum": {
        "lat": 45.5112, "lon": -73.5571, "region": "06",
        "pattern": r"\bCHUM\b|UNIVERSIT[ÉE] DE MONTR[ÉE]AL",
    },
    "montreal_jewish_general": {
        "lat": 45.4972, "lon": -73.6303, "region": "06",
        "pattern": r"JUIF|JEWISH",
    },
    "quebec_chul": {
        "lat": 46.7745, "lon": -71.2830, "region": "03",
        "pattern": r"\bCHUL\b|UNIVERSIT[ÉE] LAVAL",
    },
    "quebec_enfant_jesus": {
        "lat": 46.8336, "lon": -71.2268, "region": "03",
        "pattern": r"ENFANT-J[ÉE]SUS",
    },
}

s3 = boto3.client("s3")
_cache = None  # (facilities_in_area, flow_mapping), reused while the Lambda is warm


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


# ---------- geometry ----------

def haversine_km(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 6371.0 * 2 * math.asin(math.sqrt(a))


def km_to_box_edge(lat, lon, box):
    """Distance from a point inside the box to the box's nearest edge.
    If this is below 10 km, the 10 km circle is partly outside the collected area."""
    min_lon, min_lat, max_lon, max_lat = box
    km_lat = 111.32
    km_lon = 111.32 * math.cos(math.radians(lat))
    return round(min(
        (lat - min_lat) * km_lat,
        (max_lat - lat) * km_lat,
        (lon - min_lon) * km_lon,
        (max_lon - lon) * km_lon,
    ), 2)


# ---------- facilities ----------

def map_flow_points(facilities):
    mapping = {}
    for point, cfg in FLOW_POINTS.items():
        in_region = [
            f for f in facilities
            if f.get("region_code") == cfg["region"] and f.get("latitude") is not None
        ]
        matches = [
            f for f in in_region
            if re.search(cfg["pattern"], f.get("facility_name") or "", re.IGNORECASE)
        ]
        candidates = matches or in_region
        if not candidates:
            continue
        best = min(
            candidates,
            key=lambda f: haversine_km(cfg["lat"], cfg["lon"], f["latitude"], f["longitude"]),
        )
        # Without a name match, only accept a facility right next to the point
        if not matches and haversine_km(cfg["lat"], cfg["lon"],
                                        best["latitude"], best["longitude"]) > 1.5:
            continue
        mapping[point] = {
            "facility_id": best["facility_id"],
            "facility_name": best.get("facility_name"),
            "distance_km": round(haversine_km(cfg["lat"], cfg["lon"],
                                              best["latitude"], best["longitude"]), 2),
            "matched_by_name": bool(matches),
        }
    return mapping


def load_facilities():
    global _cache
    if _cache is None:
        rows = read_jsonl_gz(FACILITIES_KEY) or []
        in_area = []
        for f in rows:
            lat, lon = f.get("latitude"), f.get("longitude")
            if lat is None or lon is None:
                continue
            for city, box in BBOXES.items():
                if box[1] <= lat <= box[3] and box[0] <= lon <= box[2]:
                    in_area.append({**f, "city": city, "km_to_area_edge": km_to_box_edge(lat, lon, box)})
                    break
        _cache = (in_area, map_flow_points(rows))
    return _cache


# ---------- per-hour processing ----------

def process_hour(date, hour, facilities, flow_map):
    part = f"date={date}/hour={hour}"
    incidents = read_jsonl_gz(f"{CLEAN_PREFIX}incidents/{part}/incidents.jsonl.gz")
    if incidents is None:
        return None  # no traffic data collected for this hour
    flows = read_jsonl_gz(f"{CLEAN_PREFIX}flow/{part}/flow.jsonl.gz") or []

    kept = [
        i for i in incidents
        if i.get("keep_for_analysis") and i.get("lat") is not None and i.get("lon") is not None
    ]

    flow_by_facility = {}
    for fl in flows:
        m = flow_map.get(fl.get("point"))
        if m:
            flow_by_facility[m["facility_id"]] = fl

    hour_utc = f"{date}T{hour}:00:00+00:00"
    rows = []
    for f in facilities:
        dists = [
            (haversine_km(f["latitude"], f["longitude"], i["lat"], i["lon"]), i)
            for i in kept if i.get("city") == f["city"]
        ]
        within_5 = [i for d, i in dists if d <= 5]
        fl = flow_by_facility.get(f["facility_id"])

        row = {
            "hour_utc": hour_utc,
            "date": date,
            "hour": hour,
            "facility_id": f["facility_id"],
            "facility_name": f.get("facility_name"),
            "region_code": f.get("region_code"),
            "city": f["city"],
            "km_to_area_edge": f["km_to_area_edge"],
        }
        for r in RADII_KM:
            row[f"incidents_{r}km"] = sum(1 for d, _ in dists if d <= r)
        row["accidents_5km"] = sum(1 for i in within_5 if i.get("category") == "accident")
        row["jams_5km"] = sum(1 for i in within_5 if i.get("category") == "jam")
        row["delay_5km_s"] = sum(i.get("delay_s") or 0 for i in within_5)
        row["nearest_incident_km"] = round(min(d for d, _ in dists), 2) if dists else None
        row["flow_point"] = fl.get("point") if fl else None
        row["flow_speed_ratio"] = fl.get("speed_ratio") if fl else None
        row["flow_current_speed_kmh"] = fl.get("current_speed_kmh") if fl else None
        row["flow_free_flow_speed_kmh"] = fl.get("free_flow_speed_kmh") if fl else None
        row["flow_road_closure"] = fl.get("road_closure") if fl else None
        rows.append(row)

    write_jsonl_gz(f"{OUT_PREFIX}{part}/traffic_hourly.jsonl.gz", rows)
    return len(rows)


def hours_from_event(event):
    if "responsePayload" in event:
        payload = event.get("responsePayload") or {}
        return [(h["hour"][:10], h["hour"][11:13]) for h in payload.get("last_hours", [])]
    if "date" in event:
        return [(event["date"], f"{h:02d}") for h in range(24)]
    now = datetime.now(timezone.utc)
    return [(f"{now:%Y-%m-%d}", f"{now:%H}")]


def lambda_handler(event, context):
    event = event or {}
    facilities, flow_map = load_facilities()

    summary = []
    for date, hour in hours_from_event(event):
        n = process_hour(date, hour, facilities, flow_map)
        summary.append({"hour": f"{date}T{hour}", "rows": n})

    return {
        "statusCode": 200,
        "facilities_in_area": len(facilities),
        "hours_written": sum(1 for s in summary if s["rows"] is not None),
        "flow_mapping": flow_map,
        "last_hours": summary[-3:],
    }
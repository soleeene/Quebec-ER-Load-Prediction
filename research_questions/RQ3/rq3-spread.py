"""RQ3, steps 1-3: how much do same-city hospitals differ at the same moment,
and does capacity explain it?

Reads the star schema in the dwdl warehouse (RDS PostgreSQL) and produces:

  Step 1  analysis_rows  the clean hospital-hour table RQ3 is built on:
          one row per (facility, hour) in the Montreal (06) and
          Capitale-Nationale (03) regions, quality-flagged rows and null
          occupancy removed, joined to the facility's city and its capacity
          (median functional stretchers over the period).

  Step 2  city_hour_spread  one row per (city, hour) giving, across the
          hospitals reporting that hour, the count, min/max/mean/median
          occupancy, the standard deviation and the max-min range. This is
          the "how much do hospitals differ" measure. A per-city summary of
          that spread is printed and the hourly table is written to CSV for
          Tableau (the min/median/max time series per city).

  Step 3  capacity vs occupancy  does a hospital's capacity (functional
          stretcher count) explain its occupancy? Two complementary views:
            (a) cross-sectional: per facility, average occupancy over the
                period vs capacity. Pearson and Spearman correlation across
                facilities within each city.
            (b) at-a-moment: for each hour, correlate occupancy with capacity
                across that city's hospitals, then summarise the distribution
                of those hourly correlations.
          For (a) the correlation, a two-sided p-value, and n are reported;
          the per-facility scatter points are written to CSV for Tableau.

Outputs in the working directory:
    rq3-analysis-rows.csv          the step 1 table
    rq3-city-hour-spread.csv       the step 2 table
    rq3-facility-capacity.csv      the step 3(a) scatter points (per facility)
    rq3-hourly-capacity-corr.csv   the step 3(b) per-(city, hour) correlations

Connection and credentials follow update-rds-table.py: host/db/user are
hard-coded to the project warehouse, the password comes from DB_PASSWORD
(set it in a local .env file, do not commit it), TLS uses global-bundle.pem.

A (city, hour) is only included in the spread when at least MIN_HOSPITALS
hospitals reported that hour, so a lone hospital is never called a "spread".

Correlations use PostgreSQL's CORR() (Pearson) and CORR() over RANK()s
(Spearman). The two-sided p-value is derived from the correlation's
t-statistic with a pure-Python Student-t tail, so the script stays
dependency-free (no scipy/numpy), like the other scripts in this project.
"""
import csv
import math
import os

import psycopg2
from dotenv import load_dotenv

load_dotenv()

# Region codes in scope for the project (Montreal, Capitale-Nationale).
REGIONS = ("06", "03")

# A (city, hour) needs at least this many reporting hospitals before its
# spread is meaningful. Two is the minimum for a max-min range to exist;
# raise it if you want a stricter figure in the report.
MIN_HOSPITALS = 2

ANALYSIS_CSV = "rq3-analysis-rows.csv"
SPREAD_CSV = "rq3-city-hour-spread.csv"
FACILITY_CAPACITY_CSV = "rq3-facility-capacity.csv"
HOURLY_CORR_CSV = "rq3-hourly-capacity-corr.csv"

# Step 3(b): a (city, hour) needs at least this many hospitals before an
# occupancy-vs-capacity correlation across hospitals is meaningful. Three is
# the minimum for a correlation to have any residual degrees of freedom.
MIN_CORR_HOSPITALS = 3


# Step 1: the clean hospital-hour table.
#   * region 06 / 03 only
#   * drop the three data-quality timestamp flags
#   * drop rows without an occupancy reading
#   * attach the facility's city and its capacity = median functional
#     stretchers over the whole period (one stable number per facility,
#     since functional stretchers vary hour to hour)
# occupancy_pct is kept as a rate: it can exceed 100 and is NOT capped.
ANALYSIS_SQL = """
WITH scoped AS (
    SELECT f.facility_id,
           f.city,
           f.region_code,
           e.hour_utc,
           e.date_local,
           e.hour_local,
           e.occupancy_pct,
           e.stretchers_functional,
           e.stretchers_occupied
    FROM   fact_ed_hourly e
    JOIN   dim_facility   f USING (facility_id)
    WHERE  f.region_code = ANY(%(regions)s)
      AND  f.city IS NOT NULL
      AND  e.occupancy_pct IS NOT NULL
      AND  COALESCE(e.dq_ts_invalid,     FALSE) = FALSE
      AND  COALESCE(e.dq_ts_ambiguous,   FALSE) = FALSE
      AND  COALESCE(e.dq_ts_nonexistent, FALSE) = FALSE
),
capacity AS (
    SELECT facility_id,
           PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY stretchers_functional)
               AS capacity_stretchers
    FROM   scoped
    WHERE  stretchers_functional IS NOT NULL
    GROUP  BY facility_id
)
SELECT s.facility_id,
       s.city,
       s.region_code,
       s.hour_utc,
       s.date_local,
       s.hour_local,
       s.occupancy_pct,
       s.stretchers_functional,
       s.stretchers_occupied,
       c.capacity_stretchers
FROM   scoped s
LEFT   JOIN capacity c USING (facility_id)
ORDER  BY s.city, s.hour_utc, s.facility_id;
"""

# Step 2: spread across hospitals within a city at the same hour.
# Built on the same scoped/filtered set as step 1 so the two agree.
SPREAD_SQL = """
WITH scoped AS (
    SELECT f.city,
           e.hour_utc,
           e.occupancy_pct
    FROM   fact_ed_hourly e
    JOIN   dim_facility   f USING (facility_id)
    WHERE  f.region_code = ANY(%(regions)s)
      AND  f.city IS NOT NULL
      AND  e.occupancy_pct IS NOT NULL
      AND  COALESCE(e.dq_ts_invalid,     FALSE) = FALSE
      AND  COALESCE(e.dq_ts_ambiguous,   FALSE) = FALSE
      AND  COALESCE(e.dq_ts_nonexistent, FALSE) = FALSE
)
SELECT city,
       hour_utc,
       COUNT(*)                                             AS n_hospitals,
       MIN(occupancy_pct)                                   AS occ_min,
       MAX(occupancy_pct)                                   AS occ_max,
       ROUND(AVG(occupancy_pct)::numeric, 1)                AS occ_mean,
       ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP
             (ORDER BY occupancy_pct)::numeric, 1)          AS occ_median,
       ROUND(STDDEV_SAMP(occupancy_pct)::numeric, 1)        AS occ_stddev,
       MAX(occupancy_pct) - MIN(occupancy_pct)              AS occ_range
FROM   scoped
GROUP  BY city, hour_utc
HAVING COUNT(*) >= %(min_hospitals)s
ORDER  BY city, hour_utc;
"""

# Per-city summary of the hourly spread, for the console and the report.
SPREAD_SUMMARY_SQL = """
WITH scoped AS (
    SELECT f.city, e.hour_utc, e.occupancy_pct
    FROM   fact_ed_hourly e
    JOIN   dim_facility   f USING (facility_id)
    WHERE  f.region_code = ANY(%(regions)s)
      AND  f.city IS NOT NULL
      AND  e.occupancy_pct IS NOT NULL
      AND  COALESCE(e.dq_ts_invalid,     FALSE) = FALSE
      AND  COALESCE(e.dq_ts_ambiguous,   FALSE) = FALSE
      AND  COALESCE(e.dq_ts_nonexistent, FALSE) = FALSE
),
per_hour AS (
    SELECT city, hour_utc,
           COUNT(*)                            AS n_hospitals,
           MAX(occupancy_pct) - MIN(occupancy_pct) AS occ_range
    FROM   scoped
    GROUP  BY city, hour_utc
    HAVING COUNT(*) >= %(min_hospitals)s
)
SELECT city,
       COUNT(*)                                              AS hours,
       ROUND(AVG(n_hospitals)::numeric, 1)                   AS avg_hospitals,
       ROUND(AVG(occ_range)::numeric, 1)                     AS mean_range,
       ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP
             (ORDER BY occ_range)::numeric, 1)               AS median_range,
       ROUND(PERCENTILE_CONT(0.9) WITHIN GROUP
             (ORDER BY occ_range)::numeric, 1)               AS p90_range,
       MAX(occ_range)                                        AS max_range
FROM   per_hour
GROUP  BY city
ORDER  BY city;
"""


# Step 3(a): cross-sectional per-facility points. One row per facility:
# its average occupancy over the period and its capacity (median functional
# stretchers). Facilities without a capacity value are dropped (can't place
# them on the capacity axis). These are the scatter points for Tableau.
FACILITY_CAPACITY_SQL = """
WITH scoped AS (
    SELECT f.facility_id,
           f.facility_name,
           f.city,
           e.occupancy_pct,
           e.stretchers_functional
    FROM   fact_ed_hourly e
    JOIN   dim_facility   f USING (facility_id)
    WHERE  f.region_code = ANY(%(regions)s)
      AND  f.city IS NOT NULL
      AND  e.occupancy_pct IS NOT NULL
      AND  COALESCE(e.dq_ts_invalid,     FALSE) = FALSE
      AND  COALESCE(e.dq_ts_ambiguous,   FALSE) = FALSE
      AND  COALESCE(e.dq_ts_nonexistent, FALSE) = FALSE
)
SELECT facility_id,
       MAX(facility_name)                                   AS facility_name,
       city,
       COUNT(*)                                             AS n_hours,
       ROUND(AVG(occupancy_pct)::numeric, 1)                AS mean_occupancy,
       PERCENTILE_CONT(0.5) WITHIN GROUP
           (ORDER BY stretchers_functional)                 AS capacity_stretchers
FROM   scoped
GROUP  BY facility_id, city
HAVING PERCENTILE_CONT(0.5) WITHIN GROUP
           (ORDER BY stretchers_functional) IS NOT NULL
ORDER  BY city, capacity_stretchers;
"""


# Step 3(b): one row per hospital-hour with the facility's fixed capacity
# (median functional stretchers over the period) attached, so Python can
# correlate occupancy against capacity across hospitals within each single
# hour. Same scoped/filtered set as the other steps.
HOURLY_POINTS_SQL = """
WITH scoped AS (
    SELECT f.facility_id,
           f.city,
           e.hour_utc,
           e.occupancy_pct,
           e.stretchers_functional
    FROM   fact_ed_hourly e
    JOIN   dim_facility   f USING (facility_id)
    WHERE  f.region_code = ANY(%(regions)s)
      AND  f.city IS NOT NULL
      AND  e.occupancy_pct IS NOT NULL
      AND  COALESCE(e.dq_ts_invalid,     FALSE) = FALSE
      AND  COALESCE(e.dq_ts_ambiguous,   FALSE) = FALSE
      AND  COALESCE(e.dq_ts_nonexistent, FALSE) = FALSE
),
capacity AS (
    SELECT facility_id,
           PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY stretchers_functional)
               AS capacity_stretchers
    FROM   scoped
    WHERE  stretchers_functional IS NOT NULL
    GROUP  BY facility_id
)
SELECT s.city,
       s.hour_utc,
       s.facility_id,
       c.capacity_stretchers,
       s.occupancy_pct
FROM   scoped s
JOIN   capacity c USING (facility_id)
ORDER  BY s.city, s.hour_utc;
"""


def t_sf(t, df):
    """Two-sided tail of Student's t: P(|T| > |t|) with df degrees of freedom.

    Uses the regularised incomplete beta function I_x(a, b) via its continued
    fraction, the standard scipy-free route. Pure Python, no numpy.
    """
    if df <= 0:
        return float("nan")
    x = df / (df + t * t)
    # Two-sided p = I_x(df/2, 1/2).
    return _betainc(df / 2.0, 0.5, x)


def _betainc(a, b, x):
    """Regularised incomplete beta I_x(a, b), 0 <= x <= 1."""
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    lbeta = math.lgamma(a) + math.lgamma(b) - math.lgamma(a + b)
    # Lentz's continued fraction converges fast only on one side of the
    # symmetry point; evaluate it there and use the reflection
    #   I_x(a, b) = 1 - I_{1-x}(b, a)
    # for the other side. Compute inline (no recursion) so the boundary
    # x == (a+1)/(a+b+2) can't ping-pong forever.
    if x < (a + 1.0) / (a + b + 2.0):
        front = math.exp(math.log(x) * a + math.log(1.0 - x) * b - lbeta) / a
        return front * _betacf(a, b, x)
    y = 1.0 - x
    front = math.exp(math.log(y) * b + math.log(x) * a - lbeta) / b
    return 1.0 - front * _betacf(b, a, y)


def _betacf(a, b, x):
    """Continued fraction for the incomplete beta (Lentz's algorithm)."""
    tiny = 1e-30
    c = 1.0
    d = 1.0 - (a + b) * x / (a + 1.0)
    d = tiny if abs(d) < tiny else d
    d = 1.0 / d
    h = d
    for m in range(1, 200):
        m2 = 2 * m
        aa = m * (b - m) * x / ((a + m2 - 1.0) * (a + m2))
        d = 1.0 + aa * d
        d = tiny if abs(d) < tiny else d
        c = 1.0 + aa / c
        c = tiny if abs(c) < tiny else c
        d = 1.0 / d
        h *= d * c
        aa = -(a + m) * (a + b + m) * x / ((a + m2) * (a + m2 + 1.0))
        d = 1.0 + aa * d
        d = tiny if abs(d) < tiny else d
        c = 1.0 + aa / c
        c = tiny if abs(c) < tiny else c
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < 1e-12:
            break
    return h


def corr_pvalue(r, n):
    """Two-sided p-value for a correlation r from n paired observations."""
    if r is None or n is None or n < 3:
        return None
    if abs(r) >= 1.0:
        return 0.0
    df = n - 2
    t = r * math.sqrt(df / (1.0 - r * r))
    return t_sf(t, df)


def pearson(points):
    """Pearson r of (x, y) pairs, or None if it is undefined."""
    n = len(points)
    if n < 3:
        return None
    sx = sum(x for x, _ in points)
    sy = sum(y for _, y in points)
    mx, my = sx / n, sy / n
    sxx = sum((x - mx) ** 2 for x, _ in points)
    syy = sum((y - my) ** 2 for _, y in points)
    sxy = sum((x - mx) * (y - my) for x, y in points)
    if sxx == 0 or syy == 0:
        return None
    return sxy / math.sqrt(sxx * syy)


def spearman(points):
    """Spearman rho: Pearson on the ranks, average ranks for ties."""
    if len(points) < 3:
        return None
    return pearson(list(zip(_ranks([x for x, _ in points]),
                            _ranks([y for _, y in points]))))


def _ranks(values):
    """Average (fractional) ranks of values, ties sharing the mean rank."""
    order = sorted(range(len(values)), key=lambda i: values[i])
    ranks = [0.0] * len(values)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and values[order[j + 1]] == values[order[i]]:
            j += 1
        shared = (i + j) / 2.0 + 1.0  # 1-based average rank of the tie group
        for k in range(i, j + 1):
            ranks[order[k]] = shared
        i = j + 1
    return ranks


def connect():
    password = os.environ.get("DB_PASSWORD")
    if not password:
        raise SystemExit(
            "DB_PASSWORD is not set. Put it in a .env file "
            "(DB_PASSWORD=yourpassword) or set it in the shell before running."
        )
    return psycopg2.connect(
        host="dwdl-warehouse.cej42yqyc8d2.us-east-1.rds.amazonaws.com",
        port=5432,
        database="dwdl",
        user="postgres",
        password=password,
        sslmode="verify-full",
        sslrootcert="./global-bundle.pem",
    )


def run(cur, sql):
    cur.execute(sql, {"regions": list(REGIONS),
                      "min_hospitals": MIN_HOSPITALS})
    columns = [d[0] for d in cur.description]
    return columns, cur.fetchall()


def write_csv(path, columns, rows):
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(columns)
        writer.writerows(rows)


def main():
    conn = connect()
    try:
        cur = conn.cursor()

        cols, rows = run(cur, ANALYSIS_SQL)
        write_csv(ANALYSIS_CSV, cols, rows)
        facilities = len({r[0] for r in rows})
        print(f"[step 1] analysis table: {len(rows)} hospital-hour rows, "
              f"{facilities} facilities -> {ANALYSIS_CSV}")

        cols, rows = run(cur, SPREAD_SQL)
        write_csv(SPREAD_CSV, cols, rows)
        print(f"[step 2] city-hour spread: {len(rows)} (city, hour) rows "
              f"(>= {MIN_HOSPITALS} hospitals) -> {SPREAD_CSV}")

        cols, rows = run(cur, SPREAD_SUMMARY_SQL)
        width = max((len(str(r[0])) for r in rows), default=4)
        print("\n[step 2] spread of occupancy within each city "
              "(occupancy-point range across hospitals at the same hour):")
        header = (f"  {'city':<{width}}  {'hours':>6}  {'avg_hosp':>8}  "
                  f"{'mean_rng':>8}  {'med_rng':>8}  {'p90_rng':>8}  "
                  f"{'max_rng':>8}")
        print(header)
        for city, hours, avg_h, mean_r, med_r, p90_r, max_r in rows:
            print(f"  {city:<{width}}  {hours:>6}  {avg_h:>8}  "
                  f"{mean_r:>8}  {med_r:>8}  {p90_r:>8}  {max_r:>8}")

        step3(cur)
        step3b(cur)
    finally:
        conn.close()


def step3(cur):
    """Step 3(a): does capacity explain occupancy, per facility within a city."""
    cols, rows = run(cur, FACILITY_CAPACITY_SQL)
    write_csv(FACILITY_CAPACITY_CSV, cols, rows)
    print(f"\n[step 3] facility scatter points: {len(rows)} facilities "
          f"-> {FACILITY_CAPACITY_CSV}")

    # columns: facility_id, facility_name, city, n_hours, mean_occupancy,
    #          capacity_stretchers
    by_city = {}
    for _, _, city, _, mean_occ, capacity in rows:
        by_city.setdefault(city, []).append(
            (float(capacity), float(mean_occ)))

    print("\n[step 3] capacity vs mean occupancy across hospitals in a city "
          "(x = stretcher count, y = mean occupancy %):")
    print(f"  {'city':<12}  {'n':>3}  {'pearson':>8}  {'p(pears)':>9}  "
          f"{'spearman':>9}  {'p(spear)':>9}")
    for city in sorted(by_city):
        pts = by_city[city]
        n = len(pts)
        rp = pearson(pts)
        rs = spearman(pts)
        print(f"  {city:<12}  {n:>3}  {_fmt(rp):>8}  "
              f"{_fmt(corr_pvalue(rp, n), 3):>9}  "
              f"{_fmt(rs):>9}  {_fmt(corr_pvalue(rs, n), 3):>9}")
    print("\n  occupancy_pct already divides load by capacity, so a weak or "
          "near-zero correlation here is an expected, reportable result,\n"
          "  not a failure: it means bigger hospitals are not systematically "
          "fuller or emptier than small ones in the same city.")


def _quantile(sorted_vals, q):
    """Linear-interpolation quantile of an already-sorted list."""
    if not sorted_vals:
        return None
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    pos = q * (len(sorted_vals) - 1)
    lo = int(pos)
    frac = pos - lo
    if lo + 1 >= len(sorted_vals):
        return sorted_vals[lo]
    return sorted_vals[lo] * (1 - frac) + sorted_vals[lo + 1] * frac


def step3b(cur):
    """Step 3(b): at-a-moment capacity correlation, summarised per city.

    For every (city, hour) with at least MIN_CORR_HOSPITALS hospitals, correlate
    occupancy against the hospitals' (fixed) capacity across that single hour.
    Then summarise the distribution of those hourly correlations per city.
    """
    cols, rows = run(cur, HOURLY_POINTS_SQL)
    # columns: city, hour_utc, facility_id, capacity_stretchers, occupancy_pct
    groups = {}
    for city, hour_utc, _fid, capacity, occ in rows:
        groups.setdefault((city, hour_utc), []).append(
            (float(capacity), float(occ)))

    # One Pearson r per (city, hour) across the hospitals present that hour.
    out_rows = []
    hourly = {}
    for (city, hour_utc), pts in groups.items():
        if len(pts) < MIN_CORR_HOSPITALS:
            continue
        r = pearson(pts)
        if r is None:                 # capacity constant that hour: undefined
            continue
        out_rows.append((city, hour_utc, len(pts), round(r, 4)))
        hourly.setdefault(city, []).append(r)

    out_rows.sort(key=lambda x: (x[0], x[1]))
    write_csv(HOURLY_CORR_CSV,
              ["city", "hour_utc", "n_hospitals", "pearson_r"], out_rows)
    print(f"\n[step 3b] per-(city, hour) capacity correlations: "
          f"{len(out_rows)} hours (>= {MIN_CORR_HOSPITALS} hospitals) "
          f"-> {HOURLY_CORR_CSV}")

    print("\n[step 3b] distribution of the hourly occupancy-vs-capacity "
          "correlation within each city:")
    print(f"  {'city':<12}  {'hours':>6}  {'mean_r':>7}  {'median_r':>9}  "
          f"{'p25_r':>7}  {'p75_r':>7}  {'share_r>0':>10}")
    for city in sorted(hourly):
        rs = sorted(hourly[city])
        n = len(rs)
        mean_r = sum(rs) / n
        share_pos = sum(1 for r in rs if r > 0) / n
        print(f"  {city:<12}  {n:>6}  {_fmt(mean_r):>7}  "
              f"{_fmt(_quantile(rs, 0.5)):>9}  {_fmt(_quantile(rs, 0.25)):>7}  "
              f"{_fmt(_quantile(rs, 0.75)):>7}  {share_pos * 100:>9.1f}%")
    print("\n  Each hour gives one correlation across the city's hospitals; the"
          " summary is over hours.\n  A mean well above 0 with most hours "
          "positive means bigger hospitals are reliably fuller\n  at any given "
          "moment, not just on period averages (the step 3a view).")


def _fmt(value, places=3):
    return "n/a" if value is None else f"{value:.{places}f}"


if __name__ == "__main__":
    main()

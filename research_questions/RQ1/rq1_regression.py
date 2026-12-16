"""
RQ1: How much do hour, weekday, holidays, temperature and snowfall explain
stretcher occupancy?  Metric: R² per factor and combined (target >= 0.5).

Reads from the dwdl warehouse (RDS PostgreSQL), writes results to analysis/output/.

Usage (from the repo root):
    export DWDL_PASSWORD='...'          # or you will be asked for it
    .venv/bin/python analysis/rq1_regression.py

Two views of R²:
  - "within_ed": occupancy minus each ED's own average. Shows how much of the
    change OVER TIME the factors explain (differences between EDs are RQ3).
  - "with_ed_baseline": raw occupancy, with each ED's average level added as a
    factor. This is the "combined R²" the proposal targets (>= 0.5).
"""
import getpass
import os
import sys

import pandas as pd
import statsmodels.formula.api as smf

HOST = "dwdl-warehouse.cej42yqyc8d2.us-east-1.rds.amazonaws.com"
OUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output")

QUERY = """
WITH w AS (
  SELECT DISTINCT ON (city, hour_utc)
         city, hour_utc, temperature_c, precipitation_mm, snowfall_cm
  FROM fact_weather_hourly
  WHERE COALESCE(is_forecast, false) = false
  ORDER BY city, hour_utc, snapshot_time DESC NULLS LAST
)
SELECT e.facility_id, f.city, e.hour_utc, e.date_local, e.hour_local,
       e.occupancy_pct, d.weekday_num, d.is_holiday,
       w.temperature_c, w.precipitation_mm, w.snowfall_cm
FROM fact_ed_hourly e
JOIN dim_facility f ON f.facility_id = e.facility_id
JOIN dim_date d     ON d.date_key = e.date_local
JOIN w              ON w.city = f.city AND w.hour_utc = e.hour_utc
WHERE e.occupancy_pct IS NOT NULL
  AND NOT COALESCE(e.dq_ts_invalid, false)
"""

# Each factor as a model term (C() = categorical)
FACTORS = {
    "hour of day": "C(hour_local)",
    "weekday": "C(weekday_num)",
    "holiday": "is_holiday",
    "temperature": "temperature_c",
    "snowfall": "snowfall_cm",
}


def load_data():
    import psycopg2

    # Same convention as the RQ3 scripts: DB_PASSWORD in a local .env (not committed)
    env_file = os.path.join(os.path.dirname(OUT_DIR), "..", ".env")
    if os.path.exists(env_file):
        for line in open(env_file):
            if line.startswith("DB_PASSWORD="):
                os.environ.setdefault("DB_PASSWORD", line.split("=", 1)[1].strip().strip("'\""))
    password = (os.environ.get("DB_PASSWORD") or os.environ.get("DWDL_PASSWORD")
                or getpass.getpass("Warehouse password: "))
    conn = psycopg2.connect(host=HOST, port=5432, dbname="dwdl",
                            user="postgres", password=password, connect_timeout=15)
    try:
        df = pd.read_sql(QUERY, conn)
    finally:
        conn.close()
    return df


def prepare(df):
    df = df.copy()
    for col in ("occupancy_pct", "temperature_c", "precipitation_mm", "snowfall_cm"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["is_holiday"] = df["is_holiday"].fillna(False).astype(int)
    df = df.dropna(subset=["occupancy_pct", "temperature_c", "snowfall_cm",
                           "hour_local", "weekday_num"])
    df["hour_local"] = df["hour_local"].astype(int)
    df["weekday_num"] = df["weekday_num"].astype(int)
    df["occ_within"] = df["occupancy_pct"] - df.groupby("facility_id")["occupancy_pct"].transform("mean")
    return df


def r2(df, target, terms):
    formula = f"{target} ~ " + (" + ".join(terms) if terms else "1")
    return smf.ols(formula, data=df).fit().rsquared


def analyze(df):
    rows = []
    all_terms = list(FACTORS.values())

    # 1. Each factor alone (within-ED view)
    for name, term in FACTORS.items():
        rows.append({"model": f"{name} alone", "view": "within_ed",
                     "r2": r2(df, "occ_within", [term])})

    # 2. All factors together, and how much R² drops when each one is removed
    full_within = r2(df, "occ_within", all_terms)
    rows.append({"model": "all factors", "view": "within_ed", "r2": full_within})
    for name, term in FACTORS.items():
        reduced = r2(df, "occ_within", [t for t in all_terms if t != term])
        rows.append({"model": f"all minus {name}", "view": "within_ed",
                     "r2": reduced, "r2_drop": full_within - reduced})

    # 2b. Each ED with its OWN daily / weekly rhythm (RQ3's PCA found different peak times).
    #     R² of group means = R² of an OLS with that interaction as the only term.
    def group_mean_r2(keys):
        fitted = df.groupby(keys)["occ_within"].transform("mean")
        resid = df["occ_within"] - fitted
        return 1 - (resid ** 2).sum() / ((df["occ_within"] - df["occ_within"].mean()) ** 2).sum()

    rows.append({"model": "hour of day per ED", "view": "within_ed",
                 "r2": group_mean_r2(["facility_id", "hour_local"])})
    rows.append({"model": "weekday per ED", "view": "within_ed",
                 "r2": group_mean_r2(["facility_id", "weekday_num"])})
    rows.append({"model": "hour of week per ED", "view": "within_ed",
                 "r2": group_mean_r2(["facility_id", "weekday_num", "hour_local"])})

    # 3. Combined R² including each ED's baseline level (proposal target >= 0.5)
    rows.append({"model": "ED baseline only", "view": "with_ed_baseline",
                 "r2": r2(df, "occupancy_pct", ["C(facility_id)"])})
    rows.append({"model": "ED baseline + all factors", "view": "with_ed_baseline",
                 "r2": r2(df, "occupancy_pct", ["C(facility_id)"] + all_terms)})

    r2_table = pd.DataFrame(rows)
    r2_table["r2"] = r2_table["r2"].round(4)
    if "r2_drop" in r2_table:
        r2_table["r2_drop"] = r2_table["r2_drop"].round(4)

    # Coefficients of the full within-ED model, with SEs clustered by ED
    # (hours of the same ED are not independent)
    fit = smf.ols("occ_within ~ " + " + ".join(all_terms), data=df).fit(
        cov_type="cluster", cov_kwds={"groups": pd.factorize(df["facility_id"])[0]})
    coefs = pd.DataFrame({
        "coef": fit.params, "std_err": fit.bse,
        "ci_low": fit.conf_int()[0], "ci_high": fit.conf_int()[1], "p_value": fit.pvalues,
    }).round(4)
    return r2_table, coefs


def main():
    df = prepare(load_data())
    if df.empty:
        sys.exit("No rows returned - check the query and the joins.")

    print(f"Rows: {len(df):,}  EDs: {df['facility_id'].nunique()}  "
          f"Cities: {', '.join(sorted(df['city'].unique()))}")
    print(f"Period (local dates): {df['date_local'].min()} to {df['date_local'].max()}")
    print(f"Mean occupancy: {df['occupancy_pct'].mean():.1f}%   "
          f"Hours with snowfall: {(df['snowfall_cm'] > 0).mean():.1%}   "
          f"Holiday hours: {df['is_holiday'].mean():.1%}\n")

    r2_table, coefs = analyze(df)
    print(r2_table.to_string(index=False))
    print("\nKey coefficients (within-ED model, % points):")
    keep = [i for i in coefs.index if not i.startswith(("C(hour_local)", "C(weekday_num)"))]
    print(coefs.loc[keep].to_string())

    os.makedirs(OUT_DIR, exist_ok=True)
    r2_table.to_csv(os.path.join(OUT_DIR, "rq1_r2.csv"), index=False)
    coefs.to_csv(os.path.join(OUT_DIR, "rq1_coefficients.csv"))
    print(f"\nSaved rq1_r2.csv and rq1_coefficients.csv to {OUT_DIR}")


if __name__ == "__main__":
    main()
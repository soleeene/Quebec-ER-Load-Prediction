"""
RQ5: Do weather, traffic and virus data improve 1-24 h forecasts of ED occupancy
over a seasonal baseline?  Metric: MAE reduction >= 15%.  Method: time-ordered
train/test split.

Usage (from the repo root):
    .venv/bin/pip install scikit-learn
    .venv/bin/python research_questions/RQ5/rq5_forecast.py

Password: DB_PASSWORD in .env (same as the RQ1/RQ3 scripts), or typed in.

Setup
-----
At every hour t ("forecast origin") and for every ED, predict occupancy at
T = t + h for h in HORIZONS. Only information available at t is used, except
weather, which is the OBSERVED weather at T ("perfect weather forecast"). That is
an upper bound: if even perfect weather does not help, a real forecast will not.

Models (all pooled over EDs, one model per horizon):
  seasonal naive  - occupancy at the same hour one week earlier (the baseline)
  persistence     - occupancy at t
  M1              - recent occupancy (lags, 24 h mean) + calendar of T + ED
  M2              - M1 + weather at T
  M3              - M2 + latest PUBLISHED regional virus positivity (no leakage)
  M4              - M3 + traffic at t
Experiment A trains on all data since August (M1-M3).
Experiment B trains only from 10 Nov, when traffic starts (M1, M3, M4), so the
traffic effect is compared on equal terms.
Test period: origins from SPLIT onward (default 1 Dec, Quebec midnight).
"""
import getpass
import os
import sys

import numpy as np
import pandas as pd

HOST = "dwdl-warehouse.cej42yqyc8d2.us-east-1.rds.amazonaws.com"
HERE = os.path.dirname(os.path.abspath(__file__))
OUT_DIR = os.path.join(HERE, "output")
TZ = "America/Toronto"

HORIZONS = [1, 3, 6, 12, 24]
SPLIT = pd.Timestamp("2026-12-01 05:00", tz="UTC")        # 1 Dec 00:00 Quebec time
TRAFFIC_START = pd.Timestamp("2026-11-10 04:00", tz="UTC")
CITIES = ("montreal", "quebec_city")

Q_ED = """
SELECT e.facility_id, f.facility_name, f.city, f.region_code, e.hour_utc, e.occupancy_pct
FROM fact_ed_hourly e
JOIN dim_facility f ON f.facility_id = e.facility_id
WHERE f.city IN ('montreal', 'quebec_city')
  AND e.occupancy_pct IS NOT NULL
  AND NOT COALESCE(e.dq_ts_invalid, false)
"""
Q_WEATHER = """
SELECT DISTINCT ON (city, hour_utc) city, hour_utc, temperature_c, precipitation_mm, snowfall_cm
FROM fact_weather_hourly
WHERE COALESCE(is_forecast, false) = false
ORDER BY city, hour_utc, snapshot_time DESC NULLS LAST
"""
Q_TRAFFIC = """
SELECT facility_id, hour_utc, incidents_5km, accidents_5km, jams_5km, delay_5km_s, flow_speed_ratio
FROM fact_traffic_hourly
WHERE hour_utc >= '2026-11-10 04:00+00'
"""
Q_VIRUS = """
SELECT region_code, virus, week_end_date, available_from_date, pct_positive
FROM fact_virus_regional
WHERE pct_positive IS NOT NULL AND available_from_date IS NOT NULL
"""
Q_HOLIDAYS = "SELECT date_key FROM dim_date WHERE is_holiday"

WEATHER_VARS = ["temperature_c", "precipitation_mm", "snowfall_cm"]
TRAFFIC_VARS = ["incidents_5km", "accidents_5km", "jams_5km", "delay_5km_s", "flow_speed_ratio"]


# ---------------------------------------------------------------- loading

def get_password():
    # look for a .env in this folder and up to three levels above (the repo root)
    folder = HERE
    for _ in range(4):
        env_file = os.path.join(folder, ".env")
        if os.path.exists(env_file):
            for line in open(env_file):
                if line.startswith("DB_PASSWORD="):
                    os.environ.setdefault("DB_PASSWORD", line.split("=", 1)[1].strip().strip("'\""))
            break
        folder = os.path.dirname(folder)
    return (os.environ.get("DB_PASSWORD") or os.environ.get("DWDL_PASSWORD")
            or getpass.getpass("Warehouse password: "))


def load_data():
    import warnings
    import psycopg2

    conn = psycopg2.connect(host=HOST, port=5432, dbname="dwdl", user="postgres",
                            password=get_password(), connect_timeout=15)
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)  # pandas prefers SQLAlchemy; psycopg2 works fine
            data = {name: pd.read_sql(q, conn) for name, q in [
                ("ed", Q_ED), ("weather", Q_WEATHER), ("traffic", Q_TRAFFIC),
                ("virus", Q_VIRUS), ("holidays", Q_HOLIDAYS)]}
    finally:
        conn.close()
    return data


# ---------------------------------------------------------------- features

def wide(df, value, columns, times):
    """time x key matrix for one variable, on a complete hourly time index."""
    w = df.pivot_table(index="hour_utc", columns=columns, values=value, aggfunc="mean")
    return w.reindex(times)


def build(data):
    ed = data["ed"].copy()
    ed["hour_utc"] = pd.to_datetime(ed["hour_utc"], utc=True)
    ed["occupancy_pct"] = pd.to_numeric(ed["occupancy_pct"], errors="coerce")
    ed["region_code"] = ed["region_code"].astype(str).str.strip()

    times = pd.date_range(ed["hour_utc"].min(), ed["hour_utc"].max(), freq="h")
    facs = sorted(ed["facility_id"].unique())
    info = ed.drop_duplicates("facility_id").set_index("facility_id")
    occ = wide(ed, "occupancy_pct", "facility_id", times).reindex(columns=facs)

    weather = data["weather"].copy()
    weather["hour_utc"] = pd.to_datetime(weather["hour_utc"], utc=True)
    weather_w = {}
    for v in WEATHER_VARS:
        weather[v] = pd.to_numeric(weather[v], errors="coerce")
        # extend the index 24 h beyond the ED data so weather at T = t + h exists
        weather_w[v] = wide(weather, v, "city", times.union(times + pd.Timedelta(hours=24)))

    traffic = data["traffic"].copy()
    traffic["hour_utc"] = pd.to_datetime(traffic["hour_utc"], utc=True)
    traffic_w = {}
    for v in TRAFFIC_VARS:
        traffic[v] = pd.to_numeric(traffic[v], errors="coerce")
        traffic_w[v] = wide(traffic, v, "facility_id", times).reindex(columns=facs)

    # virus: latest value whose report was PUBLISHED on or before the origin's local date
    virus = data["virus"].copy()
    virus["region_code"] = virus["region_code"].astype(str).str.strip()
    virus["available_from_date"] = pd.to_datetime(virus["available_from_date"])
    virus["pct_positive"] = pd.to_numeric(virus["pct_positive"], errors="coerce")
    virus = virus.sort_values(["available_from_date", "week_end_date"])
    local_dates = times.tz_convert(TZ).tz_localize(None).normalize()
    day_index = pd.date_range(min(local_dates.min(), virus["available_from_date"].min()),
                              local_dates.max(), freq="D")
    virus_daily = {}
    for name, g in virus.groupby("virus"):
        daily = (g.pivot_table(index="available_from_date", columns="region_code",
                               values="pct_positive", aggfunc="last")
                 .reindex(day_index).ffill())
        virus_daily[name] = daily

    holidays = set(pd.to_datetime(data["holidays"]["date_key"]).dt.normalize())

    return dict(times=times, facs=facs, info=info, occ=occ, weather_w=weather_w,
                traffic_w=traffic_w, virus_daily=virus_daily, local_dates=local_dates,
                holidays=holidays)


def dataset(p, h):
    """One row per (origin hour t, ED) with target y = occupancy at t + h."""
    times, facs, occ = p["times"], p["facs"], p["occ"]
    nt, nf = len(times), len(facs)
    flat = lambda frame: frame.to_numpy(dtype=float).ravel()   # time-major, matches the index below

    cols = {
        "y": flat(occ.shift(-h)),
        "lag0": flat(occ),
        "lag1": flat(occ.shift(1)),
        "lag3": flat(occ.shift(3)),
        "lag_T24": flat(occ.shift(24 - h)),     # same hour as T, one day earlier
        "lag_T168": flat(occ.shift(168 - h)),   # same hour as T, one week earlier
        "mean24": flat(occ.rolling(24, min_periods=12).mean()),
    }

    target_local = (times + pd.Timedelta(hours=h)).tz_convert(TZ)
    cols["hour_T"] = np.repeat(target_local.hour.to_numpy(), nf)
    cols["weekday_T"] = np.repeat(target_local.weekday.to_numpy(), nf)
    target_day = target_local.tz_localize(None).normalize()
    cols["holiday_T"] = np.repeat(np.array([d in p["holidays"] for d in target_day], dtype=float), nf)
    cols["facility"] = np.tile(np.arange(nf), nt)

    city_of = [p["info"].loc[f, "city"] for f in facs]
    for v, w in p["weather_w"].items():
        at_t = w.reindex(times + pd.Timedelta(hours=h))
        cols[f"{v}_T"] = flat(at_t.reindex(columns=city_of))

    region_of = [p["info"].loc[f, "region_code"] for f in facs]
    for name, daily in p["virus_daily"].items():
        at_origin = daily.reindex(p["local_dates"]).reindex(columns=region_of)
        cols[f"virus_{name}"] = flat(at_origin)

    for v, w in p["traffic_w"].items():
        cols[v] = flat(w)

    df = pd.DataFrame(cols)
    df["t"] = np.repeat(times, nf)
    return df


# ---------------------------------------------------------------- models

def feature_sets(df):
    base = ["lag0", "lag1", "lag3", "lag_T24", "lag_T168", "mean24",
            "hour_T", "weekday_T", "holiday_T", "facility"]
    weather = [f"{v}_T" for v in WEATHER_VARS]
    virus = [c for c in df.columns if c.startswith("virus_")]
    traffic = TRAFFIC_VARS
    return [
        ("A", "M1 recent load + calendar", base, None),
        ("A", "M2 + weather", base + weather, None),
        ("A", "M3 + weather + virus", base + weather + virus, None),
        ("B", "M1 recent load + calendar", base, TRAFFIC_START),
        ("B", "M3 + weather + virus", base + weather + virus, TRAFFIC_START),
        ("B", "M4 + weather + virus + traffic", base + weather + virus + traffic, TRAFFIC_START),
    ]


def fit_predict(train, test, features):
    from sklearn.ensemble import HistGradientBoostingRegressor

    # drop features that carry no information in this training window
    # (e.g. no snowfall at all, or a column that is empty before a source started)
    features = [f for f in features if train[f].nunique(dropna=True) >= 2]
    model = HistGradientBoostingRegressor(
        loss="absolute_error", learning_rate=0.05, max_iter=300,
        categorical_features=[f == "facility" for f in features],
        early_stopping=False, random_state=0)
    model.fit(train[features], train["y"])
    return model.predict(test[features])


def evaluate(p):
    rows, predictions = [], []
    for h in HORIZONS:
        df = dataset(p, h)
        df = df[df["y"].notna() & df["lag0"].notna()]
        horizon_hours = pd.Timedelta(hours=h)
        # test rows need the seasonal baseline, so every model is scored on the same rows
        test = df[(df["t"] >= SPLIT) & df["lag_T168"].notna()]
        if test.empty:
            sys.exit("No test rows - check SPLIT against the data period.")

        def add(experiment, model, pred, n_train):
            rows.append({"horizon_h": h, "experiment": experiment, "model": model,
                         "mae": float(np.mean(np.abs(test["y"].to_numpy() - pred))),
                         "n_train": n_train, "n_test": len(test)})

        for exp in ("A", "B"):
            add(exp, "seasonal naive (same hour last week)", test["lag_T168"].to_numpy(), 0)
            add(exp, "persistence (value at t)", test["lag0"].to_numpy(), 0)

        for exp, name, feats, start in feature_sets(df):
            train = df[(df["t"] + horizon_hours) < SPLIT]
            if start is not None:
                train = train[train["t"] >= start]
            pred = fit_predict(train, test, feats)
            add(exp, name, pred, len(train))
            if exp == "A" and name.startswith("M1"):
                predictions.append(pd.DataFrame({
                    "facility_id": [p["facs"][i] for i in test["facility"]],
                    "origin_utc": test["t"].to_numpy(),
                    "target_utc": (test["t"] + horizon_hours).to_numpy(),
                    "horizon_h": h,
                    "actual_occupancy_pct": test["y"].to_numpy(),
                    "pred_m1": np.round(pred, 2),
                    "pred_seasonal_naive": test["lag_T168"].to_numpy(),
                    "pred_persistence": test["lag0"].to_numpy(),
                }))
        print(f"  horizon {h:>2} h done ({len(test):,} test rows)")

    res = pd.DataFrame(rows)
    naive = res[res["model"].str.startswith("seasonal")].set_index(["horizon_h", "experiment"])["mae"]
    m1 = res[res["model"].str.startswith("M1")].set_index(["horizon_h", "experiment"])["mae"]
    key = list(zip(res["horizon_h"], res["experiment"]))
    res["vs_seasonal_naive_pct"] = [round(100 * (1 - m / naive[k]), 1) for m, k in zip(res["mae"], key)]
    res["vs_M1_pct"] = [round(100 * (1 - m / m1[k]), 1) for m, k in zip(res["mae"], key)]
    res["mae"] = res["mae"].round(2)
    return res, pd.concat(predictions, ignore_index=True)


def latest_forecast(p, horizons=range(1, 25)):
    """M1 trained on ALL data, forecasting the next 1-24 h from the latest hour in the data."""
    origin = p["times"].max()
    out = []
    base = feature_sets(dataset(p, 1))[0][2]    # M1 features
    for h in horizons:
        df = dataset(p, h)
        train = df[df["y"].notna() & df["lag0"].notna()]
        now = df[(df["t"] == origin) & df["lag0"].notna()]
        if now.empty:
            continue
        pred = fit_predict(train, now, base)
        target = origin + pd.Timedelta(hours=h)
        out.append(pd.DataFrame({
            "facility_id": [p["facs"][i] for i in now["facility"]],
            "origin_utc": origin,
            "target_utc": target,
            "target_local": target.tz_convert(TZ).tz_localize(None),
            "horizon_h": h,
            "predicted_occupancy_pct": np.round(pred, 1),
        }))
    fc = pd.concat(out, ignore_index=True)
    names = p["info"][["facility_name", "city"]]
    return fc.join(names, on="facility_id")[
        ["facility_id", "facility_name", "city", "origin_utc", "target_utc",
         "target_local", "horizon_h", "predicted_occupancy_pct"]]


def main():
    print("Loading data from the warehouse...")
    p = build(load_data())
    print(f"EDs: {len(p['facs'])}   hours: {p['times'].min():%Y-%m-%d} to {p['times'].max():%Y-%m-%d} (UTC)")
    print(f"Train before {SPLIT:%Y-%m-%d %H:%M} UTC, test after. Experiment B trains from "
          f"{TRAFFIC_START:%Y-%m-%d %H:%M} UTC.\n")

    res, predictions = evaluate(p)

    for exp, title in [("A", "Experiment A - trained since August (no traffic)"),
                       ("B", "Experiment B - trained since 10 Nov (with traffic)")]:
        sub = res[res["experiment"] == exp]
        print(f"\n{title}\nMAE in occupancy points (lower is better):")
        print(sub.pivot(index="model", columns="horizon_h", values="mae").to_string())
        print("\nMAE reduction vs seasonal naive, % (target >= 15):")
        print(sub.pivot(index="model", columns="horizon_h", values="vs_seasonal_naive_pct").to_string())
        print("\nMAE reduction vs M1 (what the external data adds), %:")
        print(sub[sub["model"].str.startswith("M")]
              .pivot(index="model", columns="horizon_h", values="vs_M1_pct").to_string())

    os.makedirs(OUT_DIR, exist_ok=True)
    res.to_csv(os.path.join(OUT_DIR, "rq5_mae.csv"), index=False)
    predictions.to_csv(os.path.join(OUT_DIR, "rq5_test_predictions.csv"), index=False)

    print("\nForecasting the next 24 h per ED with M1 trained on all data...")
    fc = latest_forecast(p)
    fc.to_csv(os.path.join(OUT_DIR, "rq5_latest_forecast.csv"), index=False)
    print(f"  origin {fc['origin_utc'].iloc[0]:%Y-%m-%d %H:%M} UTC, {fc['facility_id'].nunique()} EDs, "
          f"{len(fc):,} rows")

    print(f"\nSaved rq5_mae.csv, rq5_test_predictions.csv and rq5_latest_forecast.csv to {OUT_DIR}")


if __name__ == "__main__":
    main()
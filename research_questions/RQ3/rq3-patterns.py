"""RQ3 temporal-pattern figures: daily and weekly occupancy profiles.

Reads rq3-analysis-rows.csv (from rq3-spread.py) and, for a chosen scope
(a whole city or a single hospital), draws two figures:

  daily   x = hour of day (0-23). Every hospital-hour is plotted as a faint
          point; median and the 25th/75th percentile are drawn as lines over
          the hours.

  weekly  x = hour of week (0-167, Monday 00:00 -> Sunday 23:00). Same
          point cloud plus median and 25th/75th percentile lines.

Plus three boxplot views of the same occupancy values:
  one box per hour of day (24 boxes), one box per hour of week (168 boxes),
  and one box per day of week (7 boxes).

The percentile lines show the typical level and spread at each time; the
point cloud shows the full variation behind them.

Hour of day and weekday come from date_local / hour_local in the CSV
(America/Toronto local time), so the patterns are in the hospitals' own
clock, not UTC.

Figures go to the figures-patterns/ folder (kept separate from the figures/
folder of scatter and histogram plots), organised into one subfolder per
figure type: daily/, weekly/, daily-box/, weekly-box/, weekday-box/.
Points are coloured by city
(Montréal blue, Québec City red), the percentile lines in a darker shade.

Usage:
    python rq3-patterns.py --montreal      # the two Montréal city figures
    python rq3-patterns.py --city CITY     # both figures for one city
    (later) all cities and every hospital, once the style is approved.
"""
import argparse
import csv
import os
import re
from datetime import date

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ANALYSIS_CSV = "rq3-analysis-rows.csv"
FACILITY_CSV = "rq3-facility-capacity.csv"
FIG_DIR = "figures-patterns"

CITY_COLOR = {"montreal": "#1f77b4", "quebec_city": "#d62728"}
CITY_LINE = {"montreal": "#0b3d66", "quebec_city": "#7f1416"}
CITY_LABEL = {"montreal": "Montréal", "quebec_city": "Québec City"}

WEEKDAY_NAMES = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


def city_label(city):
    return CITY_LABEL.get(city, city)


def city_color(city):
    return CITY_COLOR.get(city, "#555555")


def city_line_color(city):
    return CITY_LINE.get(city, "#222222")


def slugify(text):
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


def load_rows():
    """Rows with occupancy, hour of day and hour of week derived locally."""
    rows = []
    with open(ANALYSIS_CSV, encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if not r["occupancy_pct"] or not r["date_local"]:
                continue
            hour = int(r["hour_local"])
            weekday = date.fromisoformat(r["date_local"]).weekday()  # Mon=0
            rows.append({
                "facility_id": r["facility_id"],
                "city": r["city"],
                "occ": float(r["occupancy_pct"]),
                "hour_of_day": hour,
                "hour_of_week": weekday * 24 + hour,
                "day_of_week": weekday,
            })
    return rows


def quantile(sorted_values, q):
    """Linear-interpolation quantile of an already-sorted list."""
    if not sorted_values:
        return None
    if len(sorted_values) == 1:
        return sorted_values[0]
    pos = q * (len(sorted_values) - 1)
    lo = int(pos)
    frac = pos - lo
    if lo + 1 >= len(sorted_values):
        return sorted_values[lo]
    return sorted_values[lo] * (1 - frac) + sorted_values[lo + 1] * frac


def percentile_lines(rows, x_key, n_slots):
    """Per time-slot p25 / p50 / p75 of occupancy (None where no data)."""
    buckets = [[] for _ in range(n_slots)]
    for r in rows:
        buckets[r[x_key]].append(r["occ"])
    p25, p50, p75 = [], [], []
    for values in buckets:
        values.sort()
        p25.append(quantile(values, 0.25))
        p50.append(quantile(values, 0.50))
        p75.append(quantile(values, 0.75))
    return p25, p50, p75


def save(fig, subdir, name):
    """Write a figure to FIG_DIR/<subdir>/<name>, one subfolder per type."""
    out_dir = os.path.join(FIG_DIR, subdir)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, name)
    fig.savefig(path, dpi=120, bbox_inches="tight")
    plt.close(fig)
    return path


def _pattern_plot(rows, city, x_key, n_slots, title, xlabel):
    """Shared point-cloud + percentile-line plot."""
    fig, ax = plt.subplots(figsize=(11, 5) if n_slots > 24 else (8, 5))
    xs = [r[x_key] for r in rows]
    ys = [r["occ"] for r in rows]
    # Jitter the integer hour slightly so the point cloud is readable.
    jitter = [x + (hash((r["facility_id"], r["occ"])) % 100 / 100 - 0.5) * 0.7
              for x, r in zip(xs, rows)]
    ax.scatter(jitter, ys, s=3, alpha=0.08, color=city_color(city),
               edgecolors="none", zorder=1)

    slots = list(range(n_slots))
    p25, p50, p75 = percentile_lines(rows, x_key, n_slots)
    line = city_line_color(city)
    ax.plot(slots, p50, color=line, linewidth=2, zorder=3, label="median")
    ax.plot(slots, p25, color=line, linewidth=1.2, linestyle="--", zorder=3,
            label="25th / 75th percentile")
    ax.plot(slots, p75, color=line, linewidth=1.2, linestyle="--", zorder=3)

    ax.axhline(100, color="black", linestyle=":", linewidth=1, alpha=0.5)
    ax.set_ylabel("Stretcher occupancy (%)")
    ax.set_xlabel(xlabel)
    ax.set_title(title)
    ax.set_xlim(-0.5, n_slots - 0.5)
    ax.set_ylim(0, min(260, max(ys) * 1.05))
    ax.legend(loc="upper right", framealpha=0.9)
    return fig, ax


def daily_figure(rows, city, scope_label, slug):
    title = f"{scope_label} — occupancy by hour of day ({city_label(city)})"
    fig, ax = _pattern_plot(rows, city, "hour_of_day", 24, title,
                            "Hour of day (local time)")
    ax.set_xticks(range(0, 24, 2))
    return save(fig, "daily", f"daily-{slug}.png")


def weekly_figure(rows, city, scope_label, slug):
    title = f"{scope_label} — occupancy by hour of week ({city_label(city)})"
    fig, ax = _pattern_plot(rows, city, "hour_of_week", 168, title,
                            "Hour of week (local time, Mon 00:00 → Sun 23:00)")
    ax.set_xticks(range(0, 168, 24))
    ax.set_xticklabels(WEEKDAY_NAMES)
    for day_start in range(24, 168, 24):
        ax.axvline(day_start, color="grey", linewidth=0.5, alpha=0.4)
    return save(fig, "weekly", f"weekly-{slug}.png")


def _box_plot(rows, city, x_key, n_slots, title, xlabel):
    """One boxplot per time slot (median, quartiles, whiskers, outliers)."""
    buckets = [[] for _ in range(n_slots)]
    for r in rows:
        buckets[r[x_key]].append(r["occ"])

    fig, ax = plt.subplots(figsize=(11, 5) if n_slots > 24 else (9, 5))
    color = city_color(city)
    line = city_line_color(city)
    bp = ax.boxplot(
        buckets, positions=range(n_slots), widths=0.6,
        patch_artist=True, showfliers=True,
        medianprops={"color": line, "linewidth": 1.6},
        whiskerprops={"color": line}, capprops={"color": line},
        boxprops={"facecolor": color, "edgecolor": line, "alpha": 0.5},
        flierprops={"marker": ".", "markersize": 2,
                    "markerfacecolor": color, "markeredgecolor": "none",
                    "alpha": 0.3})
    for _ in bp:  # keep reference alive; no per-element tweak needed
        break

    ax.axhline(100, color="black", linestyle=":", linewidth=1, alpha=0.5)
    ax.set_ylabel("Stretcher occupancy (%)")
    ax.set_xlabel(xlabel)
    ax.set_title(title)
    ax.set_xlim(-0.5, n_slots - 0.5)
    ax.set_ylim(0, min(260, max((r["occ"] for r in rows), default=100) * 1.05))
    return fig, ax


def daily_box_figure(rows, city, scope_label, slug):
    title = (f"{scope_label} — occupancy by hour of day, boxplot "
             f"({city_label(city)})")
    fig, ax = _box_plot(rows, city, "hour_of_day", 24, title,
                        "Hour of day (local time)")
    ax.set_xticks(range(0, 24, 2))
    ax.set_xticklabels(range(0, 24, 2))
    return save(fig, "daily-box", f"daily-box-{slug}.png")


def weekly_box_figure(rows, city, scope_label, slug):
    title = (f"{scope_label} — occupancy by hour of week, boxplot "
             f"({city_label(city)})")
    fig, ax = _box_plot(rows, city, "hour_of_week", 168, title,
                        "Hour of week (local time, Mon 00:00 → Sun 23:00)")
    ax.set_xticks(range(0, 168, 24))
    ax.set_xticklabels(WEEKDAY_NAMES)
    for day_start in range(24, 168, 24):
        ax.axvline(day_start, color="grey", linewidth=0.5, alpha=0.4)
    return save(fig, "weekly-box", f"weekly-box-{slug}.png")


def weekday_box_figure(rows, city, scope_label, slug):
    """One boxplot per day of week (all hours of that day pooled)."""
    title = (f"{scope_label} — occupancy by day of week, boxplot "
             f"({city_label(city)})")
    fig, ax = _box_plot(rows, city, "day_of_week", 7, title, "Day of week")
    ax.set_xticks(range(7))
    ax.set_xticklabels(WEEKDAY_NAMES)
    return save(fig, "weekday-box", f"weekday-box-{slug}.png")


def city_figures(rows, city):
    scope = rows_for_city(rows, city)
    label = f"{city_label(city)}, all hospitals"
    d = daily_figure(scope, city, label, f"city-{city}")
    w = weekly_figure(scope, city, label, f"city-{city}")
    db = daily_box_figure(scope, city, label, f"city-{city}")
    wb = weekly_box_figure(scope, city, label, f"city-{city}")
    wdb = weekday_box_figure(scope, city, label, f"city-{city}")
    print(f"{city_label(city)}: {len(scope)} hospital-hours")
    print(f"  daily          -> {d}")
    print(f"  weekly         -> {w}")
    print(f"  hour-of-day (box)  -> {db}")
    print(f"  hour-of-week (box) -> {wb}")
    print(f"  day-of-week (box)  -> {wdb}")


def rows_for_city(rows, city):
    return [r for r in rows if r["city"] == city]


def hospital_figures(rows, fac_id, facility):
    """All five figures for one hospital."""
    scope = [r for r in rows if r["facility_id"] == fac_id]
    if not scope:
        return 0
    city = facility["city"]
    label = facility["name"]
    slug = f"hospital-{city}-{slugify(facility['name'])}-{fac_id}"
    daily_figure(scope, city, label, slug)
    weekly_figure(scope, city, label, slug)
    daily_box_figure(scope, city, label, slug)
    weekly_box_figure(scope, city, label, slug)
    weekday_box_figure(scope, city, label, slug)
    return 5


def load_facility_names():
    """facility_id -> {name, city} from the capacity CSV."""
    facilities = {}
    with open(FACILITY_CSV, encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            facilities[r["facility_id"]] = {
                "name": r["facility_name"], "city": r["city"]}
    return facilities


def all_figures(rows):
    """Both city sets plus all five figures for every hospital."""
    for city in sorted({r["city"] for r in rows}):
        city_figures(rows, city)

    facilities = load_facility_names()
    total = 0
    order = sorted(facilities, key=lambda fid: (facilities[fid]["city"],
                                                facilities[fid]["name"]))
    for fac_id in order:
        n = hospital_figures(rows, fac_id, facilities[fac_id])
        if n:
            total += n
            print(f"  {facilities[fac_id]['name']} "
                  f"({city_label(facilities[fac_id]['city'])}): {n} figures")
    print(f"\nwrote figures for {len(order)} hospitals "
          f"({total} hospital figures) to {FIG_DIR}/")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--montreal", action="store_true",
                        help="draw the Montréal city figures and stop")
    parser.add_argument("--city", help="draw the figures for one city")
    parser.add_argument("--all", action="store_true",
                        help="both cities and every hospital")
    args = parser.parse_args()

    rows = load_rows()

    if args.all:
        all_figures(rows)
        return
    if args.montreal:
        city_figures(rows, "montreal")
        return
    if args.city:
        city_figures(rows, args.city)
        return

    parser.error("choose --all, --montreal or --city CITY")


if __name__ == "__main__":
    main()

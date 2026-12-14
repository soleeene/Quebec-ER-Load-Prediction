"""RQ3 PCA: are there clear clusters of ED-load behaviour across hospitals?

One row per hospital, features = that hospital's average occupancy profile:
  daily   24 features  (mean occupancy at each hour of day, local time)
  weekly  168 features (mean occupancy at each hour of week, Mon..Sun)

PCA (via numpy SVD) reduces the profiles to two components; the hospitals are
plotted on PC1 vs PC2, coloured by city and labelled, to see whether distinct
behaviour groups appear. A k-means clustering (k chosen by the silhouette
score over k = 2..6, pure numpy) is overlaid to make any grouping explicit,
and a scree plot shows how much variance each component carries.

Two preprocessing decisions are run and stored in separate subfolders,
because hospitals differ hugely in overall level (mean occupancy ~18% to
~140%), which would otherwise dominate PC1:

  level-shape/  features are only centred (column mean removed). PC1 largely
                tracks overall busyness, so clusters here mean "how full",
                not "what rhythm".
  shape-only/   each hospital's profile is z-scored (its own mean removed, its
                own sd divided out) before PCA, so only the SHAPE of the daily
                or weekly rhythm matters. This is the better view for
                "behaviour type" independent of size.

Outputs go to figures-pca/<decision>/ :
    pca-<daily|weekly>.png                      PC1 vs PC2 scatter, clusters
    scree-<daily|weekly>.png                    explained-variance bar chart
    centroid-reconstruction-<daily|weekly>.png  each cluster centroid (first 3
                                                PCs) reverse-transformed back
                                                to a profile
A small text summary (explained variance, chosen k, cluster membership) is
printed to the console.

Inputs (from rq3-spread.py):
    rq3-analysis-rows.csv        occupancy per hospital-hour
    rq3-facility-capacity.csv    facility_id -> name, city

Run with the project virtualenv Python. Needs numpy and matplotlib only.
"""
import csv
import os
import re
from collections import defaultdict
from datetime import date

import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ANALYSIS_CSV = "rq3-analysis-rows.csv"
FACILITY_CSV = "rq3-facility-capacity.csv"
FIG_DIR = "figures-pca"

CITY_COLOR = {"montreal": "#1f77b4", "quebec_city": "#d62728"}
CITY_LABEL = {"montreal": "Montréal", "quebec_city": "Québec City"}
# Distinct marker per cluster so clusters read even when colour = city.
CLUSTER_MARKERS = ["o", "s", "^", "D", "v", "P"]
WEEKDAY_NAMES = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
RNG = np.random.default_rng(42)  # reproducible k-means starts


def city_label(city):
    return CITY_LABEL.get(city, city)


def city_color(city):
    return CITY_COLOR.get(city, "#555555")


def slugify(text):
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


# ---------- build profiles ----------

def load_facility_names():
    names = {}
    with open(FACILITY_CSV, encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            names[r["facility_id"]] = {"name": r["facility_name"],
                                       "city": r["city"]}
    return names


def build_profiles():
    """Per hospital: mean occupancy in each hour-of-day and hour-of-week slot.

    Returns facility ids, the 24-wide daily matrix and the 168-wide weekly
    matrix (rows aligned to the id list), plus the name/city lookup.
    """
    daily_sum = defaultdict(lambda: np.zeros(24))
    daily_cnt = defaultdict(lambda: np.zeros(24))
    weekly_sum = defaultdict(lambda: np.zeros(168))
    weekly_cnt = defaultdict(lambda: np.zeros(168))

    with open(ANALYSIS_CSV, encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if not r["occupancy_pct"] or not r["date_local"]:
                continue
            fid = r["facility_id"]
            occ = float(r["occupancy_pct"])
            hod = int(r["hour_local"])
            how = date.fromisoformat(r["date_local"]).weekday() * 24 + hod
            daily_sum[fid][hod] += occ
            daily_cnt[fid][hod] += 1
            weekly_sum[fid][how] += occ
            weekly_cnt[fid][how] += 1

    ids = sorted(daily_sum)
    daily = np.vstack([daily_sum[f] / np.maximum(daily_cnt[f], 1) for f in ids])
    weekly = np.vstack([weekly_sum[f] / np.maximum(weekly_cnt[f], 1)
                        for f in ids])
    return ids, daily, weekly, load_facility_names()


# ---------- PCA and clustering (numpy) ----------

def preprocess(matrix, decision):
    """level-shape: centre columns. shape-only: z-score each row (hospital)."""
    if decision == "shape-only":
        mu = matrix.mean(axis=1, keepdims=True)
        sd = matrix.std(axis=1, keepdims=True)
        sd[sd == 0] = 1.0
        return (matrix - mu) / sd
    return matrix - matrix.mean(axis=0, keepdims=True)


def pca(matrix, n=2):
    """SVD PCA. Returns scores (n PCs), explained-variance ratio, the column
    mean and the first-n components (right singular vectors), so a point in
    PC space can be reverse-transformed back to a profile with
        profile = mean + scores @ components.
    """
    mean = matrix.mean(axis=0, keepdims=True)
    x = matrix - mean
    u, s, vt = np.linalg.svd(x, full_matrices=False)
    scores = u[:, :n] * s[:n]
    var = s ** 2
    return scores, (var / var.sum()), mean[0], vt[:n]


def inverse_transform(pc_points, mean, components):
    """PC-space points -> profiles (the reverse of the PCA projection)."""
    return mean + np.asarray(pc_points) @ components


def kmeans(points, k, iters=100):
    """Minimal k-means; returns labels and within-cluster sum of squares."""
    centers = points[RNG.choice(len(points), k, replace=False)]
    labels = np.zeros(len(points), dtype=int)
    for _ in range(iters):
        d = ((points[:, None, :] - centers[None, :, :]) ** 2).sum(axis=2)
        new = d.argmin(axis=1)
        if np.array_equal(new, labels):
            break
        labels = new
        for j in range(k):
            if np.any(labels == j):
                centers[j] = points[labels == j].mean(axis=0)
    wcss = sum(((points[labels == j] - centers[j]) ** 2).sum()
               for j in range(k))
    return labels, wcss


def silhouette(points, labels):
    """Mean silhouette score; higher is a cleaner clustering."""
    n = len(points)
    dist = np.sqrt(((points[:, None, :] - points[None, :, :]) ** 2).sum(axis=2))
    scores = []
    for i in range(n):
        same = labels == labels[i]
        same[i] = False
        if not np.any(same):
            scores.append(0.0)
            continue
        a = dist[i, same].mean()
        b = min(dist[i, labels == c].mean()
                for c in set(labels) if c != labels[i])
        scores.append((b - a) / max(a, b))
    return float(np.mean(scores))


def best_k(points, k_range=range(2, 7)):
    """Pick k by the highest mean silhouette score."""
    best = None
    for k in k_range:
        if k >= len(points):
            break
        labels, _ = kmeans(points, k)
        if len(set(labels)) < k:       # a cluster went empty; skip
            continue
        score = silhouette(points, labels)
        if best is None or score > best[0]:
            best = (score, k, labels)
    return best  # (score, k, labels)


# ---------- plots ----------

def save(fig, decision, name):
    out_dir = os.path.join(FIG_DIR, decision)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, name)
    fig.savefig(path, dpi=120, bbox_inches="tight")
    plt.close(fig)
    return path


def scatter_figure(scores, evr, labels, ids, names, decision, kind):
    fig, ax = plt.subplots(figsize=(9, 7))
    for i, fid in enumerate(ids):
        city = names.get(fid, {}).get("city", "")
        marker = CLUSTER_MARKERS[labels[i] % len(CLUSTER_MARKERS)]
        ax.scatter(scores[i, 0], scores[i, 1], color=city_color(city),
                   marker=marker, s=90, edgecolors="black", linewidths=0.4,
                   zorder=3)
        short = names.get(fid, {}).get("name", fid)
        short = short if len(short) <= 34 else short[:31] + "…"
        ax.annotate(short, (scores[i, 0], scores[i, 1]), fontsize=5.5,
                    alpha=0.75, xytext=(4, 3), textcoords="offset points")

    # legends: colour = city, marker = cluster
    city_handles = [plt.Line2D([], [], marker="o", linestyle="",
                               color=city_color(c), label=city_label(c))
                    for c in sorted(set(names[f]["city"] for f in ids))]
    k = len(set(labels))
    cluster_handles = [plt.Line2D([], [], marker=CLUSTER_MARKERS[j],
                                  linestyle="", color="grey",
                                  label=f"cluster {j + 1}") for j in range(k)]
    first = ax.legend(handles=city_handles, title="City", loc="upper left",
                      framealpha=0.9)
    ax.add_artist(first)
    ax.legend(handles=cluster_handles, title="k-means", loc="lower right",
              framealpha=0.9)

    ax.axhline(0, color="grey", linewidth=0.5, alpha=0.5)
    ax.axvline(0, color="grey", linewidth=0.5, alpha=0.5)
    ax.set_xlabel(f"PC1 ({evr[0] * 100:.1f}% of variance)")
    ax.set_ylabel(f"PC2 ({evr[1] * 100:.1f}% of variance)")
    ax.set_title(f"{kind.capitalize()} occupancy profiles — PCA "
                 f"({decision}, {len(ids)} hospitals)")
    return save(fig, decision, f"pca-{kind}.png")


def centroid_reconstruction_figure(scores, labels, mean, components,
                                   decision, kind):
    """Reverse-transform each cluster's PC-space centroid back to a profile.

    The centroid is averaged over the first 3 PC scores of the cluster's
    members and reconstructed with the first 3 components, so the profile is
    more faithful than a 2-PC reconstruction (the clustering itself still
    uses the first 2 PCs). For level-shape the y-axis is occupancy %; for
    shape-only the per-hospital mean/sd were removed, so the y-axis is a
    standardised occupancy z-score (shape only, not an absolute level).
    """
    k = len(set(labels))
    n_slots = len(mean)
    centroids = np.vstack([scores[labels == j].mean(axis=0) for j in range(k)])
    profiles = inverse_transform(centroids, mean, components)

    fig, ax = plt.subplots(figsize=(11, 5) if n_slots > 24 else (9, 5))
    x = np.arange(n_slots)
    for j in range(k):
        size = int(np.sum(labels == j))
        ax.plot(x, profiles[j], marker=CLUSTER_MARKERS[j % len(CLUSTER_MARKERS)],
                markersize=4, linewidth=1.8,
                label=f"cluster {j + 1} (n={size})")

    if decision == "shape-only":
        ax.set_ylabel("Occupancy (standardised, z-score)")
        ax.axhline(0, color="black", linestyle=":", linewidth=1, alpha=0.5)
    else:
        ax.set_ylabel("Stretcher occupancy (%)")
        ax.axhline(100, color="black", linestyle=":", linewidth=1, alpha=0.5)

    if kind == "daily":
        ax.set_xlabel("Hour of day (local time)")
        ax.set_xticks(range(0, 24, 2))
    else:
        ax.set_xlabel("Hour of week (local time, Mon 00:00 → Sun 23:00)")
        ax.set_xticks(range(0, 168, 24))
        ax.set_xticklabels(WEEKDAY_NAMES)
        for day_start in range(24, 168, 24):
            ax.axvline(day_start, color="grey", linewidth=0.5, alpha=0.4)

    ax.set_xlim(-0.5, n_slots - 0.5)
    ax.set_title(f"{kind.capitalize()} profiles — cluster-centroid "
                 f"reconstruction from 3 PCs ({decision})")
    ax.legend(loc="best", framealpha=0.9)
    return save(fig, decision, f"centroid-reconstruction-{kind}.png")


def scree_figure(evr, decision, kind, n=10):
    n = min(n, len(evr))
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.bar(range(1, n + 1), evr[:n] * 100, color="#4c78a8")
    ax.plot(range(1, n + 1), np.cumsum(evr[:n]) * 100, color="#d62728",
            marker="o", label="cumulative")
    ax.set_xlabel("Principal component")
    ax.set_ylabel("Variance explained (%)")
    ax.set_title(f"{kind.capitalize()} profiles — scree ({decision})")
    ax.set_xticks(range(1, n + 1))
    ax.legend()
    return save(fig, decision, f"scree-{kind}.png")


# ---------- driver ----------

def analyse(matrix, ids, names, decision, kind):
    processed = preprocess(matrix, decision)
    # Keep 3 PCs: the 2-D scatter and clustering use the first two, the
    # centroid reconstruction uses all three for a more faithful profile.
    scores, evr, mean, components = pca(processed, n=3)
    score, k, labels = best_k(scores[:, :2])

    p1 = scatter_figure(scores[:, :2], evr, labels, ids, names, decision, kind)
    p2 = scree_figure(evr, decision, kind)
    p3 = centroid_reconstruction_figure(scores, labels, mean, components,
                                        decision, kind)

    print(f"\n[{decision} / {kind}] "
          f"PC1+PC2 variance = {(evr[0] + evr[1]) * 100:.1f}% "
          f"(PC1 {evr[0] * 100:.1f}%, PC2 {evr[1] * 100:.1f}%)")
    print(f"  best k = {k} (silhouette {score:.2f}; "
          f"{'clear' if score >= 0.5 else 'weak/overlapping'} separation)")
    for j in range(k):
        members = [names[ids[i]]["name"] for i in range(len(ids))
                   if labels[i] == j]
        print(f"  cluster {j + 1} ({len(members)}): "
              + "; ".join(sorted(members)))
    print(f"  -> {p1}\n  -> {p2}\n  -> {p3}")


def main():
    ids, daily, weekly, names = build_profiles()
    print(f"{len(ids)} hospitals; daily profile = 24 slots, "
          f"weekly profile = 168 slots.")
    for decision in ("level-shape", "shape-only"):
        analyse(daily, ids, names, decision, "daily")
        analyse(weekly, ids, names, decision, "weekly")


if __name__ == "__main__":
    main()

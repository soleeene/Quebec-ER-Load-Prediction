# RQ3 — Within-city hospital spread and the role of capacity

**Research question (RQ3):** How much do hospitals in the same city differ at
the same moment, and does capacity explain it?

**Metric (from the proposal):** spread of occupancy rate across hospitals;
correlation with stretcher count. **Method:** cross-sectional comparison and
correlation.

This document covers steps 1–4 (step 3 split into 3(a) cross-sectional and
3(b) at-a-moment capacity correlation; step 5 is the "Caveats" section), the
exploratory distribution and temporal-pattern figures, and a PCA of hospital
load profiles.

The statistics come from `rq3-spread.py` run against the `dwdl` warehouse; the
figures come from `rq3-figures.py`, `rq3-patterns.py` and `rq3-pca.py` reading
its CSV outputs. Two cities are in scope: Montréal (health region 06) and
Québec City (Capitale-Nationale, region 03). The period is 10 August 2026
onward.

**Note on figures.** The warehouse keeps growing as new hours are ingested, so
the exact counts below (row totals, hours per city) and the statistics drift
slightly with each run. The values here are from the run that produced the
committed CSVs; re-running the scripts refreshes both the numbers and the
figures together.

## Summary of findings

- Same-city hospitals differ a lot at the same hour. In Montréal the occupancy
  range across hospitals is a median of **193 points** (90th percentile 228,
  max 327); Québec City is tighter at a median of **123**.
- Montréal hospitals run much fuller than Québec City's: mean occupancy **128%**
  vs **76%** across all hospital-hours.
- Capacity partly explains occupancy, more than expected for a metric that
  already divides load by capacity. Bigger hospitals (more stretchers) tend to
  run at higher occupancy.
  - **Québec City:** Pearson **0.78** (p = 0.003), Spearman 0.73 (p = 0.007),
    n = 12 — a solid positive relationship.
  - **Montréal:** Pearson **0.50** (p = 0.039), Spearman 0.48 (p = 0.052),
    n = 17 — moderate, marginally significant.
- The capacity effect holds **at every single hour**, not just on period
  averages: the hourly occupancy-vs-capacity correlation is positive in 100%
  of hours, mean 0.45 (Montréal) and 0.63 (Québec City). This is the direct
  answer to RQ3's "at the same moment".
- Hospitals fall into distinct **behaviour types** by the shape of their daily
  load rhythm: a PCA of shape-standardised daily profiles gives four clear
  clusters (silhouette 0.55) that differ mainly in *when* the daily peak
  occurs. Weekly shape does not cluster cleanly.

## Data and scope

The analysis reads the star schema, no new ingestion:

- `fact_ed_hourly` — `facility_id`, `hour_utc`, `occupancy_pct`,
  `stretchers_functional`, `stretchers_occupied`, and the three data-quality
  timestamp flags (`dq_ts_invalid`, `dq_ts_ambiguous`, `dq_ts_nonexistent`).
- `dim_facility` — `city` and `region_code`, used to group hospitals.

"Capacity" is `stretchers_functional`. Because functional stretchers vary hour
to hour, each facility's capacity is summarised as the **median functional
stretcher count over the whole period**, one stable number per facility.

`occupancy_pct` is kept as a **rate, not a capped percentage**: it can exceed
100, and it is never clipped. This matches the warehouse, where
`stretchers_occupied` is allowed to exceed `stretchers_functional`.

## Step 1 — Clean hospital-hour table

**What:** build one clean row per (facility, hour) that every later step is
derived from.

**How:** join `fact_ed_hourly` to `dim_facility`, then filter to:

- region 06 or 03;
- `occupancy_pct` present (drop rows with no reading);
- none of the three `dq_ts_*` quality flags set.

Each row is given the facility's city and its capacity (median functional
stretchers, computed over the filtered set). Output: `rq3-analysis-rows.csv`.

**Result:** about 82,600 hospital-hour rows across 29 facilities (it grows as
new hours are ingested).

## Step 2 — Spread within a city at the same hour

**What:** measure how far apart same-city hospitals sit at the same moment —
the core "how much do hospitals differ" answer.

**How:** on the same filtered set, group by (city, hour) and compute, across
the hospitals reporting that hour: count, min, max, mean, median, sample
standard deviation, and the **max − min range** of `occupancy_pct`. A
(city, hour) is included only when **at least 2 hospitals** reported that hour
(`MIN_HOSPITALS`), so a lone hospital is never reported as a "spread". Output:
the per-hour table `rq3-city-hour-spread.csv` (the Tableau min/median/max time
series per city), plus the per-city summary below.

**Result** (occupancy-point range across hospitals at the same hour):

| City        | Hours | Avg hospitals/hour | Mean range | Median range | P90 range | Max range |
|-------------|------:|-------------------:|-----------:|-------------:|----------:|----------:|
| Montréal    |  2854 |               17.0 |      193.9 |        193.0 |     228.0 |     327.0 |
| Québec City |  2853 |               12.0 |      123.1 |        123.0 |     144.0 |     247.0 |

At a typical hour, the fullest and emptiest Montréal hospital are ~193
occupancy points apart; in Québec City ~123. The gap is large and persistent,
which is what makes the capacity question in step 3 worth asking.

## Step 3(a) — Does capacity explain occupancy? (cross-sectional)

**What:** test whether a hospital's capacity (stretcher count) explains its
occupancy, within each city.

**How:** reduce the filtered set to one point per facility — its average
occupancy over the period (y) against its capacity (x, median functional
stretchers). Facilities with no capacity value are dropped (they can't be
placed on the capacity axis). Then compute, within each city:

- **Pearson** correlation (linear association);
- **Spearman** rank correlation (monotonic association, robust to a few very
  large or very small hospitals);
- a two-sided **p-value** and the number of facilities **n** for each.

Spearman is reported alongside Pearson precisely because n is small and a
couple of large hospitals could otherwise dominate a linear fit. Output: the
per-facility scatter points `rq3-facility-capacity.csv` (the Tableau
occupancy-vs-capacity scatter).

**Result:**

| City        |  n | Pearson | p (Pearson) | Spearman | p (Spearman) |
|-------------|---:|--------:|------------:|---------:|-------------:|
| Montréal    | 17 |   0.503 |       0.039 |    0.479 |        0.052 |
| Québec City | 12 |   0.784 |       0.003 |    0.734 |        0.007 |

In both cities the correlation is positive: bigger hospitals tend to run
fuller. Québec City shows a solid, clearly significant relationship; Montréal
a moderate one.

This positive result is worth stating plainly because the null would have been
reasonable too: `occupancy_pct` already divides load by capacity, so a weak or
near-zero correlation would have been an expected, reportable finding (it would
have meant big and small hospitals run equally full). They do not — capacity is
one real driver of the within-city spread found in step 2.

### Judgement call to flag

**Montréal's Spearman p-value (0.052) is just over the 0.05 line, while its
Pearson p-value (0.039) is just under.** With only 17 hospitals the test has
low power, so significance sits right on the threshold and flips depending on
which coefficient you read. The report should present **both coefficients** and
describe Montréal as "moderate, marginally significant" rather than claiming a
clear yes or no. Québec City (p = 0.003 / 0.007) is not affected by this
caveat.

## Step 3(b) — Does capacity explain occupancy at the same moment?

**What:** step 3(a) correlates *period-average* occupancy with capacity. Step
3(b) answers the "at the same moment" wording of RQ3 directly: for every
(city, hour) it correlates each hospital's occupancy against its capacity
across the hospitals reporting that hour, then summarises the distribution of
those hourly correlations per city.

**How:** capacity per facility is the same fixed value as 3(a) (median
functional stretchers over the period), so within an hour only occupancy
varies. A (city, hour) is used only when at least `MIN_CORR_HOSPITALS` = 3
hospitals reported it (a correlation needs residual degrees of freedom). Each
hour yields one Pearson *r*; the per-hour values are written to
`rq3-hourly-capacity-corr.csv`, and the per-city summary is the distribution
over hours.

**Result:**

| City        | Hours | Mean r | Median r | p25 | p75 | Hours with r > 0 |
|-------------|------:|-------:|---------:|----:|----:|-----------------:|
| Montréal    |  2853 |  0.446 |    0.453 | 0.372 | 0.528 | 100.0% |
| Québec City |  2853 |  0.631 |    0.657 | 0.548 | 0.741 | 100.0% |

The relationship holds **at every single hour**: in both cities the hourly
correlation is positive in 100% of hours, with a mean of 0.45 (Montréal) and
0.63 (Québec City). So bigger hospitals are reliably fuller at any given
moment, not only on period averages. This is the stronger form of the step-3(a)
finding and the direct answer to RQ3's "at the same moment".

Two points for the write-up: the 3(b) correlations are **lower than 3(a)'s**
(0.45 vs 0.50 in Montréal, 0.63 vs 0.78 in Québec City) because averaging over
the period in 3(a) smooths out hour-to-hour noise and raises the coefficient;
3(b) is the more conservative, moment-by-moment figure. And the hourly *r* is
remarkably stable (tight p25–p75), so the capacity effect does not switch on
and off with time of day.

## Step 4 — What this means for the audience

RQ3's audience is hospital and ED managers, Santé Québec, and regional health
administrations comparing hospitals. In plain terms:

- **Same-city hospitals are far apart at the same moment.** At a typical hour
  the fullest and emptiest Montréal ED differ by about 193 occupancy points,
  Québec City by about 123. This is a persistent gap, not an occasional spike:
  it is the median across thousands of hours.

- **Montréal runs much fuller than Québec City.** Mean occupancy is 128% in
  Montréal versus 76% in Québec City, so Montréal EDs spend far more of their
  time over stated capacity.

- **Bigger hospitals run fuller, reliably.** Capacity (functional stretcher
  count) is positively correlated with occupancy in both cities, and the
  moment-by-moment view (step 3(b)) shows this in 100% of hours. Larger EDs
  are not just absolutely busier; they sit at a higher *occupancy rate* than
  the smaller facilities around them.

- **The gap suggests room to rebalance, with caution.** Because small
  facilities often sit well below 100% at the same hours large ones are over
  capacity, there is, in principle, slack in the system. Whether it can be used
  depends on factors outside this data (case mix, specialisation, catchment,
  transport), so this is a prompt for operational review, not a
  redistribution plan.

- **Hospitals differ in *when* they peak, not only in how full they are.** The
  PCA of shape-standardised daily profiles finds four behaviour types that
  differ mainly in the timing of the daily peak (early morning, mid-morning,
  afternoon, late/evening). Staffing and surge planning can be tuned to a
  hospital's own rhythm rather than a single city-wide curve.

**Interpretive limit to keep in mind.** `occupancy_pct` is already load divided
by capacity, so a positive occupancy–capacity correlation is a real, non-
trivial result (big hospitals run at a higher *rate*, not merely a higher
count), and a weak correlation would have been an expected, reportable finding
rather than a failure. The direction and strength seen here are therefore worth
stating plainly.

## How it was produced (reproducibility)

- Script: `rq3-spread.py`. Run with the virtualenv Python; the warehouse
  password is read from `DB_PASSWORD` in a local `.env` (not committed), and
  TLS uses `global-bundle.pem` — the same connection pattern as
  `update-rds-table.py`.
- **`rq3-spread.py` has no new dependencies.** Correlations are computed in
  Python; the two-sided p-value comes from a pure-Python Student-t tail (the
  incomplete beta function via Lentz's continued fraction). This matches
  SciPy's values to three or more decimal places in spot checks (e.g.
  t = 2.228, df = 10 → p ≈ 0.05), and avoids adding SciPy/NumPy/pandas to the
  stats path.
- The **figure scripts do add dependencies**: `rq3-figures.py` and
  `rq3-patterns.py` need matplotlib; `rq3-pca.py` needs NumPy and matplotlib.
  These were installed into the project virtualenv for the plots.
- One bug was found and fixed while testing the statistics: the incomplete-beta
  routine recursed infinitely at the exact symmetry point `x = (a+1)/(a+b+2)`;
  it now evaluates both sides of the reflection inline, without recursion.
- Two knobs at the top of `rq3-spread.py`: `MIN_HOSPITALS` (currently 2, used
  by step 2) and `MIN_CORR_HOSPITALS` (currently 3, used by step 3(b)), plus
  `REGIONS` (06, 03).

## Exploratory figures

Two sets of figures accompany the statistics, grouped in separate folders.

**Distribution figures (`figures/`), from `rq3-figures.py`:**

- `scatter-capacity-{city}.png` — mean occupancy vs capacity, one per city,
  each hospital labelled (the visual of the step-3(a) correlation).
- `hist-city-{city}.png` — occupancy distribution pooling all hospitals in a
  city.
- `hist-hospital-{city}-{name}-{id}.png` — occupancy distribution per hospital
  (29 files).

Histograms use 20-point occupancy bins and show the **proportion of hours** in
each bin (not raw counts), so hospitals with different amounts of data are
comparable. Both axes are fixed across every hospital histogram: x on 0–200,
y on a shared maximum. Montréal is drawn in blue, Québec City in red, with a
100% reference line. The two city histograms contrast clearly: Montréal's
occupancy sits mostly above 100% (mean 128%), with most hours spread across the
100–200% bins; Québec City is lower (mean 76%) and peaks in the 100–120% bin.
So **Montréal hospitals run fuller on average**, and spend far more of their
time over capacity. (The 180–200% bin is open-ended, so every reading ≥ 180%
is clipped into it, which is why it carries the most mass for Montréal.)

**Temporal-pattern figures (`figures-patterns/`), from `rq3-patterns.py`:**
five views per scope (2 cities + 29 hospitals = 31 files each), one subfolder
per figure type:

- `daily/` and `weekly/` — every hospital-hour as a faint point cloud (x =
  hour of day 0–23, or hour of week 0–167 in local time), with median and
  25th/75th-percentile lines over the hours.
- `daily-box/` — one boxplot per hour of day (24 boxes).
- `weekly-box/` — one boxplot per hour of week (168 boxes).
- `weekday-box/` — one boxplot per day of week (7 boxes).

All share the 100% reference line and a 260% y-cap (a few extreme outliers are
clipped from view; the percentile lines and boxes are unaffected). Local time
(America/Toronto) is used so the daily shape is in the hospitals' own clock.
These show a midday occupancy peak (~10–14h) and weekdays running fuller than
the weekend.

## PCA: are there clusters of ED-load behaviour?

**Question:** beyond how full each hospital is, do hospitals fall into distinct
*behaviour types* by the shape of their daily or weekly load rhythm?

**What:** one row per hospital, features = that hospital's average occupancy
profile — 24 values (mean occupancy per hour of day) for the daily view, 168
values (mean per hour of week) for the weekly view. All 29 hospitals cover all
24/168 slots, so the profiles are complete. PCA reduces each profile to a few
components; hospitals are plotted on PC1 vs PC2 and grouped with k-means (k
chosen by the silhouette score over k = 2–6).

**How:** PCA via NumPy SVD (the standard, numerically stable way to compute the
same principal components an eigendecomposition of the covariance matrix would
give), k-means and the silhouette in plain NumPy, with a fixed random seed for
reproducibility. Two preprocessing decisions are run and stored in separate
subfolders, because hospitals differ enormously in overall level (per-facility
mean occupancy ranges from about 18% to 214%), which would otherwise dominate
the first component:

- **`level-shape/`** — features only centred. PC1 then captures overall
  busyness.
- **`shape-only/`** — each hospital's profile is z-scored (its own mean and sd
  removed) before PCA, so only the *shape* of the rhythm matters. This is the
  view for "behaviour type" independent of hospital size.

Each decision produces, per daily/weekly: `pca-*.png` (PC1 vs PC2 scatter,
colour = city, marker = cluster, labels = hospital), `scree-*.png`
(explained-variance bars), and `centroid-reconstruction-*.png` (see below).

**Result:**

| View | PC1 | PC2 | PC1+PC2 | best k | silhouette | separation |
|------|----:|----:|--------:|-------:|-----------:|------------|
| level-shape / daily  | 98.0% | 1.6% | 99.6% | 3 | 0.66 | clear |
| level-shape / weekly | 96.6% | 1.6% | 98.2% | 3 | 0.66 | clear |
| shape-only / daily   | 56.4% | 25.4% | 81.8% | 4 | 0.55 | clear |
| shape-only / weekly  | 33.8% | 22.4% | 56.3% | 4 | 0.41 | weak/overlapping |

- **level-shape:** PC1 alone holds ~98% of the variance and is essentially
  overall occupancy level. Its three clusters just separate big busy hospitals
  from mid-sized from small/quiet ones — the same size signal as the step-3
  capacity correlation, not a new finding.
- **shape-only / daily (the behaviour-type view):** after removing each
  hospital's level, variance spreads across components and k = 4 clusters
  separate clearly (silhouette 0.55). The clusters differ mainly in **when the
  daily peak occurs**: an early-day peak (~07h), a mid-morning peak (~09h), an
  afternoon peak (~13–14h), and a late/broad peak holding high into the evening.
- **shape-only / weekly:** the weakest result (silhouette 0.41, only ~56% of
  variance in two PCs). Weekly *shape* does not cluster cleanly; this should be
  reported as "no clear weekly behaviour grouping" rather than over-reading the
  four groups.

**Centroid reconstruction.** Each `centroid-reconstruction-*.png` reverse-
transforms a cluster's centroid back into an actual occupancy profile, so the
clusters can be read as curves rather than abstract points. The centroid is
averaged over the first **3** PC scores of the cluster's members and
reconstructed with the first **3** components (`profile = mean + scores @
components`), which keeps more of the true shape than a 2-PC reconstruction;
the clustering itself still uses the first 2 PCs. For `level-shape` the y-axis
is occupancy %; for `shape-only` the per-hospital mean and sd were removed, so
the y-axis is a standardised z-score (shape, not absolute level). The
shape-only daily reconstruction is the clearest read of the four behaviour
types, showing their peaks at distinct hours of the day.

### Judgement call to flag (PCA)

The headline depends entirely on **whether the profiles are standardised**.
Without it (`level-shape`), PC1 = 98% is just hospital size, and "clusters"
restate the capacity finding. The behaviour-type question is answered by the
**shape-only daily** view; the write-up should lead with that and show
`level-shape` only to make the point that size otherwise swamps the signal.
Two further caveats: n = 29 is small for clustering (the chosen k and the
silhouette can shift with the random seed), and k-means assumes roughly round
clusters. If the daily shape-only grouping becomes a report figure, confirm it
with a second method (e.g. hierarchical clustering / a dendrogram).

## Step 5 — Caveats for the write-up

- The warehouse grows as new hours are ingested, so the counts and statistics
  here drift slightly between runs. Regenerate the CSVs and figures together
  before quoting exact numbers in the final report.
- Short history (Aug 2026 onward) and the rolling-7-day source mean uneven
  coverage; per-facility hour counts are in `rq3-facility-capacity.csv`.
- Hospitals missing from some hours would bias the spread, which is why
  (city, hour) rows need at least `MIN_HOSPITALS` reporters (step 2) and
  `MIN_CORR_HOSPITALS` reporters (step 3(b)).
- `occupancy_pct` is a rate and can exceed 100%; it is not capped anywhere in
  this analysis.

## Outputs

Data tables (from `rq3-spread.py`):

| File | Contents |
|------|----------|
| `rq3-analysis-rows.csv`         | Step 1 clean hospital-hour table (~82,600 rows). |
| `rq3-city-hour-spread.csv`      | Step 2 per-(city, hour) spread (~5,700 rows, ≥ 2 hospitals). |
| `rq3-facility-capacity.csv`     | Step 3(a) per-facility scatter points (29 facilities). |
| `rq3-hourly-capacity-corr.csv`  | Step 3(b) per-(city, hour) occupancy-vs-capacity correlations (~5,700 hours, ≥ 3 hospitals). |

Figures:

| Folder | Script | Contents |
|--------|--------|----------|
| `figures/`          | `rq3-figures.py`  | Capacity scatters and occupancy histograms (per city and per hospital). |
| `figures-patterns/` | `rq3-patterns.py` | Daily/weekly point-cloud and boxplot profiles, one subfolder per figure type. |
| `figures-pca/`      | `rq3-pca.py`      | PCA scatter, scree and centroid-reconstruction plots, in `level-shape/` and `shape-only/` subfolders. |

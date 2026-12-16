-- RQ2: Do traffic incidents and low road speeds coincide with higher ED load
-- in the following hours, and does incident type matter?
-- Run against the dwdl warehouse (RDS PostgreSQL). Traffic is complete from
-- 2026-11-10 04:00 UTC, so both queries start there.


-- Query 1: first comparison (event vs no-event hours, no confidence intervals)
-- Output: rq2_event_counts.csv (18 rows: 3 event types x 6 hours)
WITH base AS (
  SELECT t.facility_id, t.hour_utc, t.hour_local,
         t.accidents_5km, t.jams_5km, t.flow_speed_ratio,
         e0.occupancy_pct AS occ0
  FROM fact_traffic_hourly t
  JOIN fact_ed_hourly e0 USING (facility_id, hour_utc)
  WHERE t.hour_utc >= '2026-11-10 04:00+00'
    AND e0.occupancy_pct IS NOT NULL
    AND NOT COALESCE(e0.dq_ts_invalid, false)
),
lags AS (
  SELECT b.*, k, e.occupancy_pct - b.occ0 AS delta
  FROM base b
  CROSS JOIN generate_series(1, 6) AS k
  JOIN fact_ed_hourly e
    ON e.facility_id = b.facility_id
   AND e.hour_utc = b.hour_utc + k * interval '1 hour'
  WHERE e.occupancy_pct IS NOT NULL
),
adj AS (
  -- remove the normal pattern for this ED at this time of day
  SELECT *, delta - AVG(delta) OVER (PARTITION BY facility_id, hour_local, k) AS delta_adj
  FROM lags
),
events AS (
  SELECT 'accident'  AS event_type, k, (accidents_5km > 0)      AS is_event, delta_adj FROM adj
  UNION ALL
  SELECT 'jam',                     k, (jams_5km > 0),                       delta_adj FROM adj
  UNION ALL
  SELECT 'low_speed',               k, (flow_speed_ratio < 0.6),             delta_adj FROM adj
  WHERE flow_speed_ratio IS NOT NULL
)
SELECT event_type,
       k AS hours_after,
       COUNT(*) FILTER (WHERE is_event)     AS n_event,
       COUNT(*) FILTER (WHERE NOT is_event) AS n_no_event,
       ROUND(AVG(delta_adj) FILTER (WHERE is_event), 2)     AS mean_change_event,
       ROUND(AVG(delta_adj) FILTER (WHERE NOT is_event), 2) AS mean_change_no_event,
       ROUND(AVG(delta_adj) FILTER (WHERE is_event)
           - AVG(delta_adj) FILTER (WHERE NOT is_event), 2) AS diff_pct_points
FROM events
GROUP BY event_type, k
ORDER BY event_type, k;


-- Query 2: main result, within the same ED and day, with 95% confidence intervals
-- heavy_congestion = the 25% of hours with the most delay within 5 km of each ED
-- low_speed        = flow speed below 60% of normal at the 4 flow hospitals
-- Output: rq2_effects_ci.csv (12 rows: 2 event types x 6 hours)
WITH base AS (
  SELECT t.facility_id, t.hour_utc, t.hour_local, t.date_local,
         t.delay_5km_s, t.flow_speed_ratio,
         e0.occupancy_pct AS occ0
  FROM fact_traffic_hourly t
  JOIN fact_ed_hourly e0
    ON e0.facility_id = t.facility_id AND e0.hour_utc = t.hour_utc
  WHERE t.hour_utc >= '2026-11-10 04:00+00'
    AND e0.occupancy_pct IS NOT NULL
    AND NOT COALESCE(e0.dq_ts_invalid, false)
),
thresholds AS (
  SELECT facility_id,
         percentile_cont(0.75) WITHIN GROUP (ORDER BY delay_5km_s) AS p75_delay
  FROM base GROUP BY facility_id
),
lags AS (
  SELECT b.*, k, e.occupancy_pct - b.occ0 AS delta
  FROM base b
  CROSS JOIN generate_series(1, 6) AS k
  JOIN fact_ed_hourly e
    ON e.facility_id = b.facility_id
   AND e.hour_utc = b.hour_utc + k * interval '1 hour'
  WHERE e.occupancy_pct IS NOT NULL
),
adj AS (
  SELECT *, delta - AVG(delta) OVER (PARTITION BY facility_id, hour_local, k) AS delta_adj
  FROM lags
),
events AS (
  SELECT 'heavy_congestion' AS event_type, a.facility_id, a.date_local, a.k,
         (a.delay_5km_s >= th.p75_delay AND a.delay_5km_s > 0) AS is_event, a.delta_adj
  FROM adj a JOIN thresholds th ON th.facility_id = a.facility_id
  UNION ALL
  SELECT 'low_speed', facility_id, date_local, k,
         (flow_speed_ratio < 0.6), delta_adj
  FROM adj WHERE flow_speed_ratio IS NOT NULL
),
daily AS (
  -- event minus no-event difference within the same ED and local day
  SELECT event_type, k, facility_id, date_local,
         AVG(delta_adj) FILTER (WHERE is_event)
       - AVG(delta_adj) FILTER (WHERE NOT is_event) AS diff
  FROM events
  GROUP BY event_type, k, facility_id, date_local
  HAVING COUNT(*) FILTER (WHERE is_event) > 0
     AND COUNT(*) FILTER (WHERE NOT is_event) > 0
)
SELECT event_type,
       k AS hours_after,
       COUNT(*) AS n_ed_days,
       ROUND(AVG(diff), 2) AS diff_pct_points,
       ROUND((AVG(diff) - 1.96 * STDDEV(diff) / SQRT(COUNT(*)))::numeric, 2) AS ci_low,
       ROUND((AVG(diff) + 1.96 * STDDEV(diff) / SQRT(COUNT(*)))::numeric, 2) AS ci_high
FROM daily
GROUP BY event_type, k
ORDER BY event_type, k;
-- ===========================================================================
-- NYC 311 Pipeline - 10 analytical queries against the Gold star schema
--
-- Run these in a Databricks SQL warehouse or a notebook %sql cell.
-- They assume the catalog/schema from src/config.py:
--     catalog  workspace
--     schema   nyc311_gold
-- If your catalog differs, change the USE statement below - nothing else.
--
-- Every query reads the fact at its natural grain (one row per service
-- request), so no query double counts. Where a measure only makes sense for
-- closed requests, the filter is explicit and stated in a comment.
-- ===========================================================================

USE CATALOG workspace;
USE SCHEMA nyc311_gold;


-- ---------------------------------------------------------------------------
-- 1. Requests by borough: count, share of total, rank
--
-- Grain of result: one row per borough.
-- NULL borough is kept as 'UNKNOWN' rather than dropped, so the percentages
-- add up to 100% and nothing is silently hidden.
-- ---------------------------------------------------------------------------
SELECT
    COALESCE(l.borough, 'UNKNOWN')                                AS borough,
    COUNT(*)                                                      AS requests,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)            AS pct_of_total,
    RANK() OVER (ORDER BY COUNT(*) DESC)                          AS borough_rank
FROM fact_service_requests f
JOIN dim_location l
  ON f.location_key = l.location_key
GROUP BY COALESCE(l.borough, 'UNKNOWN')
ORDER BY requests DESC;


-- ---------------------------------------------------------------------------
-- 2. Resolution time by agency: mean and median hours
--
-- Grain of result: one row per agency.
-- CLOSED REQUESTS ONLY. Including open requests would understate every
-- average, because an open request has no resolution time yet - it is not a
-- fast one. resolution_hours is NULL unless the request closed validly
-- (closed_date >= created_date), which the quality rules guarantee.
-- Median via percentile_approx: exact percentiles need a full sort, and the
-- approximation is well within tolerance for an operational report.
-- ---------------------------------------------------------------------------
SELECT
    a.agency,
    a.agency_name,
    COUNT(*)                                                      AS closed_requests,
    ROUND(AVG(f.resolution_hours), 2)                             AS avg_resolution_hours,
    ROUND(PERCENTILE_APPROX(f.resolution_hours, 0.5), 2)          AS median_resolution_hours,
    ROUND(PERCENTILE_APPROX(f.resolution_hours, 0.9), 2)          AS p90_resolution_hours,
    ROUND(MIN(f.resolution_hours), 2)                             AS fastest_hours,
    ROUND(MAX(f.resolution_hours), 2)                             AS slowest_hours
FROM fact_service_requests f
JOIN dim_agency a
  ON f.agency_key = a.agency_key
WHERE f.is_closed                       -- closed only, see comment above
  AND f.resolution_hours IS NOT NULL
GROUP BY a.agency, a.agency_name
HAVING COUNT(*) >= 10                   -- suppress noise from tiny agencies
ORDER BY median_resolution_hours DESC;


-- ---------------------------------------------------------------------------
-- 3. Open backlog by borough and agency, bucketed by age
--
-- Grain of result: one row per (borough, agency).
-- OPEN REQUESTS ONLY - that is what a backlog is. open_age_days is populated
-- only when is_closed is false, so the two measures can never be mixed.
-- Buckets: 0-7, 8-30, 31+ days.
-- ---------------------------------------------------------------------------
SELECT
    COALESCE(l.borough, 'UNKNOWN')                                AS borough,
    a.agency,
    COUNT(*)                                                      AS open_requests,
    COUNT_IF(f.open_age_days <= 7)                                AS age_0_7_days,
    COUNT_IF(f.open_age_days > 7  AND f.open_age_days <= 30)      AS age_8_30_days,
    COUNT_IF(f.open_age_days > 30)                                AS age_31_plus_days,
    ROUND(AVG(f.open_age_days), 1)                                AS avg_age_days,
    ROUND(MAX(f.open_age_days), 1)                                AS oldest_age_days
FROM fact_service_requests f
JOIN dim_location l
  ON f.location_key = l.location_key
JOIN dim_agency a
  ON f.agency_key = a.agency_key
WHERE NOT f.is_closed                   -- backlog = still open
GROUP BY COALESCE(l.borough, 'UNKNOWN'), a.agency
ORDER BY open_requests DESC
LIMIT 40;


-- ---------------------------------------------------------------------------
-- 4. Top complaint types, with volume by day of week and hour of day
--
-- Grain of result: one row per complaint type (top 10 by volume).
-- Day of week comes from dim_date so the naming is consistent everywhere,
-- hour comes off the fact's created_date, since dim_date is at day grain.
-- The peak day/hour use MAX_BY, which picks the label belonging to the
-- largest count rather than the alphabetically largest label.
-- ---------------------------------------------------------------------------
WITH per_type_day_hour AS (
    SELECT
        c.complaint_type,
        d.day_name,
        d.is_weekend,
        HOUR(f.created_date)    AS hour_of_day,
        COUNT(*)                AS requests
    FROM fact_service_requests f
    JOIN dim_complaint_type c
      ON f.complaint_type_key = c.complaint_type_key
    JOIN dim_date d
      ON f.created_date_key = d.date_key
    GROUP BY c.complaint_type, d.day_name, d.is_weekend, HOUR(f.created_date)
),
per_type AS (
    SELECT
        complaint_type,
        SUM(requests)                                             AS total_requests,
        MAX_BY(day_name,    requests)                             AS peak_day,
        MAX_BY(hour_of_day, requests)                             AS peak_hour,
        SUM(CASE WHEN is_weekend     THEN requests ELSE 0 END)    AS weekend_requests,
        SUM(CASE WHEN NOT is_weekend THEN requests ELSE 0 END)    AS weekday_requests
    FROM per_type_day_hour
    GROUP BY complaint_type
)
SELECT
    complaint_type,
    total_requests,
    peak_day,
    peak_hour,
    weekday_requests,
    weekend_requests,
    ROUND(100.0 * weekend_requests / total_requests, 1)            AS pct_weekend
FROM per_type
ORDER BY total_requests DESC
LIMIT 10;


-- ---------------------------------------------------------------------------
-- 5. Top ZIP codes with their single most common complaint type
--
-- Grain of result: one row per ZIP (top 15 by volume).
-- Two-step because "most common complaint per ZIP" is a per-group argmax:
-- count by (zip, complaint), rank within zip, keep rank 1. Ties broken by
-- complaint_type so the output is deterministic across runs.
-- ZIPs are NULL for requests with no valid ZIP, and those are excluded here
-- because a 'top ZIP' list of unknowns is not useful. The count of such
-- requests is in DATA_QUALITY.md.
-- ---------------------------------------------------------------------------
WITH zip_complaint AS (
    SELECT
        l.incident_zip,
        l.borough,
        c.complaint_type,
        COUNT(*) AS requests
    FROM fact_service_requests f
    JOIN dim_location l
      ON f.location_key = l.location_key
    JOIN dim_complaint_type c
      ON f.complaint_type_key = c.complaint_type_key
    WHERE l.incident_zip IS NOT NULL
    GROUP BY l.incident_zip, l.borough, c.complaint_type
),
zip_totals AS (
    SELECT incident_zip, SUM(requests) AS total_requests
    FROM zip_complaint
    GROUP BY incident_zip
),
ranked AS (
    SELECT
        zc.*,
        ROW_NUMBER() OVER (
            PARTITION BY zc.incident_zip
            ORDER BY zc.requests DESC, zc.complaint_type ASC
        ) AS rn
    FROM zip_complaint zc
)
SELECT
    r.incident_zip,
    MAX(r.borough)                                                AS borough,
    t.total_requests,
    MAX(r.complaint_type)                                         AS top_complaint_type,
    MAX(r.requests)                                               AS top_complaint_requests,
    ROUND(100.0 * MAX(r.requests) / t.total_requests, 1)          AS pct_of_zip
FROM ranked r
JOIN zip_totals t
  ON r.incident_zip = t.incident_zip
WHERE r.rn = 1
GROUP BY r.incident_zip, t.total_requests
ORDER BY t.total_requests DESC
LIMIT 15;


-- ---------------------------------------------------------------------------
-- 6. Service level by agency: share resolved within 1 day and within 7 days
--
-- Business need: the standard SLA view. A median hides the tail; "what share
-- did we close within a day / a week" is how service targets are written.
-- Grain of result: one row per agency.
-- CLOSED REQUESTS ONLY, for the same reason as query 2. Agencies with fewer
-- than 50 closed requests are excluded: a percentage over a handful of
-- requests swings too much to compare.
-- Ordered worst first, so the agencies that need attention lead the list.
-- ---------------------------------------------------------------------------
SELECT
    a.agency,
    a.agency_name,
    COUNT(*)                                                      AS closed_requests,
    ROUND(100.0 * COUNT_IF(f.resolution_hours <= 24)  / COUNT(*), 1)
                                                                  AS pct_within_1_day,
    ROUND(100.0 * COUNT_IF(f.resolution_hours <= 168) / COUNT(*), 1)
                                                                  AS pct_within_7_days,
    ROUND(PERCENTILE_APPROX(f.resolution_hours, 0.5), 2)          AS median_resolution_hours
FROM fact_service_requests f
JOIN dim_agency a
  ON f.agency_key = a.agency_key
WHERE f.resolution_hours IS NOT NULL    -- closed, validly
GROUP BY a.agency, a.agency_name
HAVING COUNT(*) >= 50
ORDER BY pct_within_7_days ASC, closed_requests DESC;


-- ---------------------------------------------------------------------------
-- 7. Reporting channel mix by borough
--
-- Business need: where to invest in digital channels and call-centre
-- staffing. A borough that still phones in most requests needs the call
-- centre; one that is mostly online/mobile is where app features pay off.
-- Grain of result: one row per borough.
-- open_data_channel_type values are PHONE, ONLINE, MOBILE, OTHER, UNKNOWN;
-- anything else, including NULL, is counted as other/unknown so the four
-- shares always total 100%.
-- ---------------------------------------------------------------------------
SELECT
    COALESCE(l.borough, 'UNKNOWN')                                AS borough,
    COUNT(*)                                                      AS requests,
    ROUND(100.0 * COUNT_IF(UPPER(f.open_data_channel_type) = 'PHONE')  / COUNT(*), 1)
                                                                  AS pct_phone,
    ROUND(100.0 * COUNT_IF(UPPER(f.open_data_channel_type) = 'ONLINE') / COUNT(*), 1)
                                                                  AS pct_online,
    ROUND(100.0 * COUNT_IF(UPPER(f.open_data_channel_type) = 'MOBILE') / COUNT(*), 1)
                                                                  AS pct_mobile,
    ROUND(100.0 * COUNT_IF(COALESCE(UPPER(f.open_data_channel_type), '')
                           NOT IN ('PHONE', 'ONLINE', 'MOBILE')) / COUNT(*), 1)
                                                                  AS pct_other_or_unknown
FROM fact_service_requests f
JOIN dim_location l
  ON f.location_key = l.location_key
GROUP BY COALESCE(l.borough, 'UNKNOWN')
ORDER BY requests DESC;


-- ---------------------------------------------------------------------------
-- 8. Complaint types that wait longest for a fix
--
-- Business need: prioritisation. Query 2 says which agency is slow; this
-- says which problem is slow, which is what a resident experiences.
-- Grain of result: one row per complaint type (15 slowest by median).
-- CLOSED REQUESTS ONLY. Types with fewer than 50 closed requests excluded.
-- still_open shows how much of the same problem is waiting right now.
-- ---------------------------------------------------------------------------
SELECT
    c.complaint_type,
    COUNT_IF(f.resolution_hours IS NOT NULL)                      AS closed_requests,
    COUNT_IF(NOT f.is_closed)                                     AS still_open,
    ROUND(PERCENTILE_APPROX(f.resolution_hours, 0.5) / 24, 1)    AS median_days_to_close,
    ROUND(PERCENTILE_APPROX(f.resolution_hours, 0.9) / 24, 1)    AS p90_days_to_close
FROM fact_service_requests f
JOIN dim_complaint_type c
  ON f.complaint_type_key = c.complaint_type_key
GROUP BY c.complaint_type
HAVING COUNT_IF(f.resolution_hours IS NOT NULL) >= 50
ORDER BY median_days_to_close DESC
LIMIT 15;


-- ---------------------------------------------------------------------------
-- 9. Service equity: the same complaint, borough by borough
--
-- Business need: fairness. Comparing boroughs on all complaints mixes very
-- different problems; comparing them on the SAME complaint type shows
-- whether one borough waits longer for the same fix.
-- Grain of result: one row per (complaint type, borough), for the 5 complaint
-- types with the most closed requests.
-- CLOSED REQUESTS ONLY. UNKNOWN borough excluded (no borough to compare).
-- ratio_to_citywide: 1.0 = the citywide median; 2.0 = twice as slow.
-- ---------------------------------------------------------------------------
WITH closed AS (
    SELECT
        c.complaint_type,
        l.borough,
        f.resolution_hours
    FROM fact_service_requests f
    JOIN dim_complaint_type c
      ON f.complaint_type_key = c.complaint_type_key
    JOIN dim_location l
      ON f.location_key = l.location_key
    WHERE f.resolution_hours IS NOT NULL
      AND l.borough IS NOT NULL
      AND l.borough <> 'UNKNOWN'
),
top_types AS (
    SELECT complaint_type
    FROM closed
    GROUP BY complaint_type
    ORDER BY COUNT(*) DESC
    LIMIT 5
),
citywide AS (
    SELECT
        complaint_type,
        PERCENTILE_APPROX(resolution_hours, 0.5)                  AS citywide_median_hours
    FROM closed
    WHERE complaint_type IN (SELECT complaint_type FROM top_types)
    GROUP BY complaint_type
)
SELECT
    b.complaint_type,
    b.borough,
    COUNT(*)                                                      AS closed_requests,
    ROUND(PERCENTILE_APPROX(b.resolution_hours, 0.5), 2)          AS median_resolution_hours,
    ROUND(w.citywide_median_hours, 2)                             AS citywide_median_hours,
    ROUND(PERCENTILE_APPROX(b.resolution_hours, 0.5)
          / NULLIF(w.citywide_median_hours, 0), 2)                AS ratio_to_citywide
FROM closed b
JOIN citywide w
  ON b.complaint_type = w.complaint_type
GROUP BY b.complaint_type, b.borough, w.citywide_median_hours
HAVING COUNT(*) >= 20
ORDER BY b.complaint_type, ratio_to_citywide DESC;


-- ---------------------------------------------------------------------------
-- 10. Is the City keeping up? Requests opened vs closed per day
--
-- Business need: the backlog trend. If more requests open than close day
-- after day, the backlog is growing.
-- Grain of result: one row per calendar day, the last 14 days of data.
-- Opened counts by created_date, closed by closed_date, each through
-- dim_date so days with zero activity still appear as zero, not as a gap.
-- Caveat: the pipeline loads requests UPDATED in its window, so "opened"
-- counts only requests the window touched. Read it as a trend, not a census.
-- ---------------------------------------------------------------------------
WITH bounds AS (
    SELECT MAX(CAST(created_date AS DATE))                        AS last_day
    FROM fact_service_requests
),
opened AS (
    SELECT created_date_key AS date_key, COUNT(*) AS opened
    FROM fact_service_requests
    GROUP BY created_date_key
),
closed AS (
    SELECT closed_date_key AS date_key, COUNT(*) AS closed
    FROM fact_service_requests
    WHERE closed_date_key IS NOT NULL
    GROUP BY closed_date_key
)
SELECT
    d.calendar_date,
    d.day_name,
    COALESCE(o.opened, 0)                                         AS opened,
    COALESCE(c.closed, 0)                                         AS closed,
    COALESCE(o.opened, 0) - COALESCE(c.closed, 0)                 AS net_backlog_change
FROM dim_date d
CROSS JOIN bounds b
LEFT JOIN opened o
  ON d.date_key = o.date_key
LEFT JOIN closed c
  ON d.date_key = c.date_key
WHERE d.calendar_date BETWEEN DATE_SUB(b.last_day, 13) AND b.last_day
ORDER BY d.calendar_date;

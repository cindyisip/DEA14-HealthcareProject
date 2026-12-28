-- =====================================================================
-- DEA14 healthcare staffing metrics: verification queries (Redshift)
-- Where to run: Redshift query editor v2, workgroup rswg-01,
--               database dea14, schema cms
-- Every query only reads data. Nothing here changes a table.
-- Expected values are from the CMS files loaded in December 2026
-- (staffing dates April 1 to June 30, 2024).
-- =====================================================================


-- ---------------------------------------------------------------------
-- CHECK 1. Row counts, before and after each run of transform-01
-- Purpose:  confirm that every table loaded, with a before count to compare
-- Expected: all five were 0 before the first load. After it:
--           dim_facility 14,831; fact_daily_staffing 1,325,324;
--           fact_quality 59,256; dim_date 91 (one row per day)
-- ---------------------------------------------------------------------
SELECT 'dim_state' AS table_name, COUNT(*) AS row_count FROM cms.dim_state
UNION ALL SELECT 'dim_date',            COUNT(*) FROM cms.dim_date
UNION ALL SELECT 'dim_facility',        COUNT(*) FROM cms.dim_facility
UNION ALL SELECT 'fact_daily_staffing', COUNT(*) FROM cms.fact_daily_staffing
UNION ALL SELECT 'fact_quality',        COUNT(*) FROM cms.fact_quality;


-- ---------------------------------------------------------------------
-- CHECK 2. Overall occupancy
-- Purpose:  residents divided by certified beds, and how many rows qualify
-- Expected: total_rows 1,325,324; rows_used 1,323,777; occupancy_pct 77.8
--           The 1,547 rows left out are 17 facilities x 91 days
--           with no bed count
-- ---------------------------------------------------------------------
SELECT
  COUNT(*) AS total_rows,                             -- should match CHECK 1
  COUNT(CASE WHEN f.certified_beds > 0
              AND s.mds_census IS NOT NULL
             THEN 1 END) AS rows_used,                -- rows with both beds and residents
  ROUND(100.0
        * SUM(CASE WHEN f.certified_beds > 0
                   THEN s.mds_census END)             -- residents, summed over all days
        / SUM(CASE WHEN f.certified_beds > 0
                    AND s.mds_census IS NOT NULL
                   THEN f.certified_beds END)         -- beds, for the same rows only
       , 1) AS occupancy_pct
FROM cms.fact_daily_staffing s
LEFT JOIN cms.dim_facility f ON f.ccn = s.ccn;        -- LEFT JOIN keeps unmatched rows in total_rows


-- ---------------------------------------------------------------------
-- CHECK 3. Occupancy by state
-- Purpose:  confirm that splitting by state loses no rows
-- Expected: all_rows_used is 1,323,777 on every line, same as CHECK 2.
--           North Dakota is highest (about 90%), Montana lowest (about 61%)
-- ---------------------------------------------------------------------
SELECT
  f.state_code,
  COUNT(DISTINCT s.ccn) AS facilities,
  ROUND(100.0 * SUM(s.mds_census)
              / SUM(f.certified_beds), 1) AS occupancy_pct,
  SUM(COUNT(*)) OVER () AS all_rows_used              -- total across all states, repeated per line
FROM cms.fact_daily_staffing s
JOIN cms.dim_facility f ON f.ccn = s.ccn
WHERE f.certified_beds > 0                            -- same rule as rows_used in CHECK 2
  AND s.mds_census IS NOT NULL
GROUP BY f.state_code
ORDER BY occupancy_pct DESC;


-- ---------------------------------------------------------------------
-- CHECK 4. Quality measures and the period each one covers
-- Purpose:  find the rehospitalization measure and confirm its dates
-- Expected: measure 521 is short-stay residents rehospitalized after a
--           nursing home admission, April 1, 2023 to March 31, 2024.
--           It ends the day before the staffing data starts, so the two
--           can be compared, but one cannot be said to cause the other
-- ---------------------------------------------------------------------
SELECT
  measure_code,
  measure_description,
  measure_period,
  COUNT(*)              AS total_rows,
  COUNT(adjusted_score) AS rows_with_score,           -- COUNT(column) skips empty scores
  ROUND(AVG(adjusted_score), 2) AS avg_score
FROM cms.fact_quality
GROUP BY 1, 2, 3
ORDER BY 1;


-- ---------------------------------------------------------------------
-- CHECK 5. Rehospitalization and nurse hours by state (Chart 6)
-- Purpose:  confirm the numbers behind the chart
-- Expected: Louisiana has the highest rehosp_pct (27.4), Wyoming the lowest.
--           Alaska shows about 6.6 nurse hours, same as the dashboard.
--           Puerto Rico is left out because no facility there has a score
-- ---------------------------------------------------------------------
WITH rehosp AS (                                      -- one row per state from the quality table
  SELECT f.state_code,
         COUNT(q.adjusted_score)         AS facilities_with_score,
         ROUND(AVG(q.adjusted_score), 1) AS rehosp_pct
  FROM cms.fact_quality q
  JOIN cms.dim_facility f ON f.ccn = q.ccn
  WHERE q.measure_code = '521'                        -- rehospitalization measure from CHECK 4
  GROUP BY f.state_code
  HAVING COUNT(q.adjusted_score) > 0                  -- drops states with no scored facility
),
staffing AS (                                         -- one row per state from the staffing table
  SELECT state_code,
         ROUND(AVG(hprd_total), 2) AS nurse_hours_per_resident_day
  FROM cms.fact_daily_staffing
  GROUP BY state_code
)
SELECT r.state_code,
       r.facilities_with_score,
       r.rehosp_pct,
       s.nurse_hours_per_resident_day
FROM rehosp r
JOIN staffing s ON s.state_code = r.state_code
ORDER BY r.rehosp_pct DESC;


-- ---------------------------------------------------------------------
-- CHECK 6. Lowest-staffed facilities, before any filter
-- Purpose:  see whether very low averages are real or a reporting problem
-- Expected: Bear Mountain shows 91 days reported and 87 days with zero
--           nurse hours, so only 4 days have usable data. This is why
--           Chart 7 needs the two filters in CHECK 7
-- ---------------------------------------------------------------------
SELECT
  f.provider_name,
  MIN(f.state_code)                                       AS state,
  MIN(f.staffing_rating)                                  AS staffing_rating,
  COUNT(*)                                                AS days_reported,        -- one row per facility per day
  SUM(CASE WHEN s.mds_census > 0 THEN 1 ELSE 0 END)       AS days_with_residents,
  SUM(CASE WHEN s.total_nurse_hrs = 0 THEN 1 ELSE 0 END)  AS days_zero_hours,      -- days with no hours reported
  ROUND(AVG(s.mds_census::DECIMAL(10,2)), 1)              AS avg_residents,
  ROUND(AVG(s.total_nurse_hrs), 1)                        AS avg_nurse_hours,
  ROUND(AVG(s.hprd_total), 3)                             AS avg_hprd              -- nurse hours per resident day
FROM cms.fact_daily_staffing s
JOIN cms.dim_facility f ON f.ccn = s.ccn
GROUP BY f.provider_name
HAVING AVG(s.hprd_total) IS NOT NULL
ORDER BY AVG(s.hprd_total)                                -- lowest staffing first
LIMIT 10;


-- ---------------------------------------------------------------------
-- CHECK 7. The 10 lowest-staffed facilities, with both filters (Chart 7)
-- Purpose:  confirm the facilities and hours shown on the chart
-- Expected: hours run from 1.19 (North Village Park, MO) to
--           1.59 (Medicalodges Paola, KS), against 3.84 overall
-- ---------------------------------------------------------------------
SELECT
  f.provider_name,
  MIN(f.state_code)                           AS state,
  ROUND(AVG(s.mds_census::DECIMAL(10,2)), 1)  AS avg_residents_per_day,
  ROUND(AVG(s.hprd_total), 2)                 AS nurse_hours_per_resident_day
FROM cms.fact_daily_staffing s
JOIN cms.dim_facility f ON f.ccn = s.ccn
WHERE s.hprd_total >= 1                       -- filter 1: leaves out days below 1 nurse hour per resident
GROUP BY f.provider_name
HAVING COUNT(s.hprd_total) >= 80              -- filter 2: at least 80 of the 91 days must be usable
ORDER BY AVG(s.hprd_total)
LIMIT 10;


-- ---------------------------------------------------------------------
-- CHECK 8. Staffing against patient load: Missouri and North Dakota
-- Purpose:  show the mismatch between how full the facilities are
--           (Chart 5) and how many nurse hours residents get (Chart 2)
-- Expected: North Dakota is about 90% occupied with about 4.5 nurse hours.
--           Missouri is only about 68% occupied, yet has the lowest nurse
--           hours of any state, 3.36. A fuller state here is better staffed,
--           so occupancy alone does not explain the low hours
-- ---------------------------------------------------------------------
SELECT
  f.state_code,
  COUNT(DISTINCT s.ccn) AS facilities,
  ROUND(100.0
        * SUM(CASE WHEN f.certified_beds > 0
                   THEN s.mds_census END)             -- residents, summed over all days
        / SUM(CASE WHEN f.certified_beds > 0
                    AND s.mds_census IS NOT NULL
                   THEN f.certified_beds END)         -- certified beds, for the same rows
       , 1) AS occupancy_pct,                         -- patient load, same rule as CHECK 3
  ROUND(AVG(s.hprd_total), 2)
        AS nurse_hours_per_resident_day,              -- staffing, same average as Chart 2
  ROUND(AVG(s.hprd_total)
        - (SELECT AVG(hprd_total)
           FROM cms.fact_daily_staffing), 2)
        AS difference_from_overall                    -- below 0 means under the overall 3.84
FROM cms.fact_daily_staffing s
JOIN cms.dim_facility f ON f.ccn = s.ccn
WHERE f.state_code IN ('MO', 'ND')                    -- remove this line to compare every state
GROUP BY f.state_code
ORDER BY nurse_hours_per_resident_day;                -- lowest staffing first


-- ---------------------------------------------------------------------
-- CHECK 9. Bear Mountain, summary
-- Purpose:  show why its average is not reliable
-- Expected: 91 days reported, 87 with zero nurse hours, 4 usable,
--           with about 134 residents a day
-- ---------------------------------------------------------------------
SELECT
  f.ccn,
  f.provider_name,
  f.state_code,
  COUNT(*)                                                AS days_reported,
  SUM(CASE WHEN s.total_nurse_hrs = 0 THEN 1 ELSE 0 END)  AS days_zero_hours,
  SUM(CASE WHEN s.total_nurse_hrs > 0 THEN 1 ELSE 0 END)  AS days_with_hours,      -- the only usable days
  ROUND(AVG(s.mds_census::DECIMAL(10,2)), 1)              AS avg_residents,
  ROUND(AVG(s.hprd_total), 3)                             AS avg_hprd_all_days,    -- pulled down by the zero days
  ROUND(AVG(CASE WHEN s.total_nurse_hrs > 0
                 THEN s.hprd_total END), 3)               AS avg_hprd_usable_days  -- only days with hours
FROM cms.fact_daily_staffing s
JOIN cms.dim_facility f ON f.ccn = s.ccn
WHERE f.provider_name ILIKE '%bear mountain%'             -- ILIKE ignores upper and lower case
GROUP BY f.ccn, f.provider_name, f.state_code;            -- one line per facility if more than one matches


-- ---------------------------------------------------------------------
-- CHECK 10. Bear Mountain, day by day
-- Purpose:  see exactly which days have nurse hours
-- Expected: 91 lines, with residents every day but hours on only 4 days
-- ---------------------------------------------------------------------
SELECT
  d.full_date,
  d.day_name,
  f.provider_name,
  s.mds_census       AS residents,
  s.total_nurse_hrs,                                      -- 0 means no hours were reported that day
  s.hprd_total,                                           -- nurse hours divided by residents
  CASE WHEN s.total_nurse_hrs = 0
       THEN 'no hours reported'
       ELSE 'usable' END AS day_status
FROM cms.fact_daily_staffing s
JOIN cms.dim_facility f ON f.ccn = s.ccn
JOIN cms.dim_date d     ON d.date_key = s.date_key        -- turns the date key into a real date
WHERE f.provider_name ILIKE '%bear mountain%'
ORDER BY f.provider_name, d.full_date;


-- ---------------------------------------------------------------------
-- CHECK 11. Sylvia Thompson, day by day
-- Purpose:  show the resident counts in the millions that push its nurse
--           hours per resident day close to zero
-- Expected: some days with a resident count far above the certified beds.
--           This is why Chart 7 leaves out days below 1 nurse hour
-- ---------------------------------------------------------------------
SELECT
  d.full_date,
  f.provider_name,
  f.state_code,
  f.certified_beds,                                       -- the most residents it is certified for
  s.mds_census       AS residents,                        -- not realistic when it is in the millions
  s.total_nurse_hrs,
  s.hprd_total                                            -- nurse hours divided by residents
FROM cms.fact_daily_staffing s
JOIN cms.dim_facility f ON f.ccn = s.ccn
JOIN cms.dim_date d     ON d.date_key = s.date_key
WHERE f.provider_name ILIKE '%sylvia thompson%'
ORDER BY s.mds_census DESC, d.full_date;                  -- largest resident counts first


-- ---------------------------------------------------------------------
-- CHECK 12. Any other facility with an unrealistic resident count
-- Purpose:  find out whether Sylvia Thompson is the only one
-- Expected: Sylvia Thompson is listed. Others were not checked before,
--           so any other name here is a new finding
-- ---------------------------------------------------------------------
SELECT
  f.ccn,
  f.provider_name,
  f.state_code,
  f.certified_beds,
  COUNT(*)            AS days_affected,
  MAX(s.mds_census)   AS highest_residents,
  MIN(s.hprd_total)   AS lowest_hprd
FROM cms.fact_daily_staffing s
JOIN cms.dim_facility f ON f.ccn = s.ccn
WHERE s.mds_census > 2000                                 -- cutoff chosen for this check, change it if needed
GROUP BY f.ccn, f.provider_name, f.state_code, f.certified_beds
ORDER BY highest_residents DESC;


-- ---------------------------------------------------------------------
-- CHECK 13. Do those resident counts change the occupancy result?
-- Purpose:  compare occupancy with and without the unrealistic rows
-- Expected: the first figure is 77.8, same as CHECK 2. If the second one
--           is different, the unrealistic rows affect Chart 5
-- ---------------------------------------------------------------------
SELECT
  ROUND(100.0 * SUM(s.mds_census)
        / SUM(f.certified_beds), 1)  AS occupancy_all_rows,
  ROUND(100.0
        * SUM(CASE WHEN s.mds_census <= 2000
                   THEN s.mds_census END)
        / SUM(CASE WHEN s.mds_census <= 2000
                   THEN f.certified_beds END)
       , 1)                          AS occupancy_without_them  -- same cutoff as CHECK 12
FROM cms.fact_daily_staffing s
JOIN cms.dim_facility f ON f.ccn = s.ccn
WHERE f.certified_beds > 0
  AND s.mds_census IS NOT NULL;

-- DEA14 healthcare staffing metrics
-- Checks and metric queries, Redshift Serverless, database dea14, schema cms

-- 1. Row counts, run before and after each load
SELECT 'dim_state' AS table_name, COUNT(*) AS row_count FROM cms.dim_state
UNION ALL SELECT 'dim_date', COUNT(*) FROM cms.dim_date
UNION ALL SELECT 'dim_facility', COUNT(*) FROM cms.dim_facility
UNION ALL SELECT 'fact_daily_staffing', COUNT(*) FROM cms.fact_daily_staffing
UNION ALL SELECT 'fact_quality', COUNT(*) FROM cms.fact_quality;

-- 2. Occupancy, all states: residents divided by certified beds
SELECT
  COUNT(*) AS total_rows,
  COUNT(CASE WHEN f.certified_beds > 0
        AND s.mds_census IS NOT NULL THEN 1 END) AS rows_used,
  ROUND(100.0
    * SUM(CASE WHEN f.certified_beds > 0 THEN s.mds_census END)
    / SUM(CASE WHEN f.certified_beds > 0
          AND s.mds_census IS NOT NULL THEN f.certified_beds END)
  , 1) AS occupancy_pct
FROM cms.fact_daily_staffing s
LEFT JOIN cms.dim_facility f ON f.ccn = s.ccn;

-- 3. Occupancy by state
SELECT
  f.state_code,
  COUNT(DISTINCT s.ccn) AS facilities,
  ROUND(100.0 * SUM(s.mds_census)
    / SUM(f.certified_beds), 1) AS occupancy_pct,
  SUM(COUNT(*)) OVER () AS all_rows_used
FROM cms.fact_daily_staffing s
JOIN cms.dim_facility f ON f.ccn = s.ccn
WHERE f.certified_beds > 0
  AND s.mds_census IS NOT NULL
GROUP BY f.state_code
ORDER BY occupancy_pct DESC;

-- 4. Quality measures available, with their periods
SELECT measure_code,
       measure_description,
       measure_period,
       COUNT(*) AS total_rows,
       COUNT(adjusted_score) AS rows_with_score,
       ROUND(AVG(adjusted_score), 2) AS avg_score
FROM cms.fact_quality
GROUP BY 1, 2, 3
ORDER BY 1;

-- 5. Rehospitalization rate and nurse hours by state
--    Measure 521: short-stay residents rehospitalized after a nursing home admission
--    This is the custom SQL behind the QuickSight dataset for the comparison chart
SELECT r.state_code,
       r.facilities_with_score,
       r.rehosp_pct,
       s.nurse_hours_per_resident_day
FROM (
  SELECT f.state_code,
         COUNT(q.adjusted_score) AS facilities_with_score,
         ROUND(AVG(q.adjusted_score), 1) AS rehosp_pct
  FROM cms.fact_quality q
  JOIN cms.dim_facility f ON f.ccn = q.ccn
  WHERE q.measure_code = '521'
  GROUP BY f.state_code
  HAVING COUNT(q.adjusted_score) > 0
) r
JOIN (
  SELECT state_code,
         ROUND(AVG(hprd_total), 2) AS nurse_hours_per_resident_day
  FROM cms.fact_daily_staffing
  GROUP BY state_code
) s ON s.state_code = r.state_code;

-- 6. The 10 lowest-staffed facilities
SELECT f.provider_name,
       ROUND(AVG(s.hprd_total), 2) AS nurse_hours_per_resident_day
FROM cms.fact_daily_staffing s
JOIN cms.dim_facility f ON f.ccn = s.ccn
WHERE s.hprd_total >= 1
GROUP BY f.provider_name
HAVING COUNT(s.hprd_total) >= 80
ORDER BY AVG(s.hprd_total)
LIMIT 10;

-- 7. Two facilities with unrealistic records, the reason for the filters in query 6
SELECT f.provider_name,
       MAX(f.certified_beds) AS certified_beds,
       MAX(s.mds_census) AS highest_residents,
       COUNT(*) AS days_reported,
       SUM(CASE WHEN s.total_nurse_hrs = 0 THEN 1 ELSE 0 END) AS days_zero_hours
FROM cms.fact_daily_staffing s
JOIN cms.dim_facility f ON f.ccn = s.ccn
WHERE f.provider_name ILIKE '%bear mountain%'
   OR f.provider_name ILIKE '%sylvia thompson%'
GROUP BY f.provider_name;

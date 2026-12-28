-- =====================================================================
-- DEA14 healthcare staffing metrics: verification queries (Athena)
-- Where to run: Athena, database dea14_dev_raw
--               (tables made by the Glue crawler over S3 raw/)
-- Purpose of this file: look at the source rows before any cleaning.
-- Every query only reads data.
-- Some raw columns keep their quotation marks, so the queries remove them
-- or match with LIKE.
-- =====================================================================


-- ---------------------------------------------------------------------
-- RAW CHECK 1. The crawler reads the files
-- Purpose:  confirm that a table made by the crawler returns every row
-- Expected: 145,354
-- ---------------------------------------------------------------------
SELECT COUNT(*) AS row_count
FROM dea14_dev_raw.nh_ownership_oct2024;


-- ---------------------------------------------------------------------
-- RAW CHECK 2. Zero-hour days in the source staffing file
-- Purpose:  confirm that Bear Mountain's zero hours come from the CMS file
--           and not from the transform job
-- Expected: compare with CHECK 6 in the Redshift file, which shows
--           87 zero-hour days out of 91
-- ---------------------------------------------------------------------
SELECT
  provnum, provname, state,
  COUNT(*)                                        AS days,
  SUM(CASE WHEN total_hrs = 0 THEN 1 ELSE 0 END)  AS days_zero_hours,
  ROUND(SUM(total_hrs), 2)                        AS total_hours
FROM (
  -- Add up the 8 nurse roles, the same ones transform-01 adds up.
  -- REPLACE removes quotation marks, TRY_CAST turns text into a number,
  -- COALESCE counts an empty value as 0.
  SELECT provnum, provname, state,
         COALESCE(TRY_CAST(REPLACE(CAST(hrs_rndon    AS varchar), '"', '') AS double), 0)  -- RN director of nursing
       + COALESCE(TRY_CAST(REPLACE(CAST(hrs_rnadmin  AS varchar), '"', '') AS double), 0)  -- RN with administrative duties
       + COALESCE(TRY_CAST(REPLACE(CAST(hrs_rn       AS varchar), '"', '') AS double), 0)  -- RN
       + COALESCE(TRY_CAST(REPLACE(CAST(hrs_lpnadmin AS varchar), '"', '') AS double), 0)  -- LPN with administrative duties
       + COALESCE(TRY_CAST(REPLACE(CAST(hrs_lpn      AS varchar), '"', '') AS double), 0)  -- LPN
       + COALESCE(TRY_CAST(REPLACE(CAST(hrs_cna      AS varchar), '"', '') AS double), 0)  -- certified nurse aide
       + COALESCE(TRY_CAST(REPLACE(CAST(hrs_natrn    AS varchar), '"', '') AS double), 0)  -- nurse aide in training
       + COALESCE(TRY_CAST(REPLACE(CAST(hrs_medaide  AS varchar), '"', '') AS double), 0)  -- medication aide
         AS total_hrs
  FROM dea14_dev_raw.pbj_daily_nurse_staffing_q2_2024
  WHERE lower(provname) LIKE '%bear%'             -- also matches other names with "bear" in them
) t
GROUP BY provnum, provname, state
ORDER BY total_hours;


-- ---------------------------------------------------------------------
-- RAW CHECK 3. Rehospitalization scores in the source quality file
-- Purpose:  show the facility rows behind a state's average on Chart 6
-- Expected: one row per facility. The average of "adjusted score" across
--           all Louisiana facilities is 27.4 (LIMIT 50 shows a sample)
-- ---------------------------------------------------------------------
SELECT *
FROM dea14_dev_raw.nh_qualitymsr_claims_oct2024
WHERE "measure code" LIKE '%521%'                 -- column names with spaces need double quotes
  AND "state" LIKE '%LA%'
LIMIT 50;


-- ---------------------------------------------------------------------
-- RAW CHECK 4. Sylvia Thompson in the source staffing file
-- Purpose:  confirm that the resident counts in the millions come from the
--           CMS file and not from the transform job
-- Expected: the same large counts as CHECK 11 in the Redshift file
-- ---------------------------------------------------------------------
SELECT
  provnum, provname, state, workdate,
  mdscensus,                                      -- resident count exactly as CMS sent it
  hrs_rn, hrs_lpn, hrs_cna                        -- the three main nurse roles, for comparison
FROM dea14_dev_raw.pbj_daily_nurse_staffing_q2_2024
WHERE lower(provname) LIKE '%sylvia thompson%'
ORDER BY TRY_CAST(REPLACE(CAST(mdscensus AS varchar), '"', '') AS double) DESC;  -- largest first

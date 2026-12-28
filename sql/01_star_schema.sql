CREATE SCHEMA IF NOT EXISTS cms;

CREATE TABLE IF NOT EXISTS cms.dim_state (
  state_code CHAR(2) NOT NULL,
  state_name VARCHAR(50),
  census_region VARCHAR(20),
  load_ts TIMESTAMP DEFAULT GETDATE(),
  PRIMARY KEY (state_code)
) DISTSTYLE ALL;

CREATE TABLE IF NOT EXISTS cms.dim_date (
  date_key INTEGER NOT NULL,
  full_date DATE NOT NULL,
  year_num SMALLINT,
  quarter_num SMALLINT,
  month_num SMALLINT,
  month_name VARCHAR(10),
  day_of_month SMALLINT,
  day_of_week SMALLINT,
  day_name VARCHAR(10),
  is_weekend BOOLEAN,
  PRIMARY KEY (date_key)
) DISTSTYLE ALL SORTKEY (full_date);

CREATE TABLE IF NOT EXISTS cms.dim_facility (
  ccn VARCHAR(10) NOT NULL,
  provider_name VARCHAR(255),
  address VARCHAR(255),
  city VARCHAR(100),
  state_code CHAR(2),
  zip_code VARCHAR(10),
  county_name VARCHAR(100),
  ownership_type VARCHAR(100),
  certified_beds INTEGER,
  avg_residents_per_day DECIMAL(10,2),
  overall_rating SMALLINT,
  health_inspection_rating SMALLINT,
  staffing_rating SMALLINT,
  quality_rating SMALLINT,
  load_ts TIMESTAMP DEFAULT GETDATE(),
  PRIMARY KEY (ccn)
) DISTSTYLE ALL SORTKEY (ccn);

CREATE TABLE IF NOT EXISTS cms.fact_daily_staffing (
  ccn VARCHAR(10) NOT NULL,
  date_key INTEGER NOT NULL,
  state_code CHAR(2),
  mds_census INTEGER,
  hrs_rndon DECIMAL(10,2),
  hrs_rnadmin DECIMAL(10,2),
  hrs_rn DECIMAL(10,2),
  hrs_lpnadmin DECIMAL(10,2),
  hrs_lpn DECIMAL(10,2),
  hrs_cna DECIMAL(10,2),
  hrs_natrn DECIMAL(10,2),
  hrs_medaide DECIMAL(10,2),
  total_nurse_hrs DECIMAL(12,2),
  total_emp_hrs DECIMAL(12,2),
  total_ctr_hrs DECIMAL(12,2),
  hprd_total DECIMAL(8,3),
  load_ts TIMESTAMP DEFAULT GETDATE(),
  FOREIGN KEY (ccn) REFERENCES cms.dim_facility (ccn),
  FOREIGN KEY (date_key) REFERENCES cms.dim_date (date_key)
) DISTKEY (ccn) SORTKEY (date_key);

CREATE TABLE IF NOT EXISTS cms.fact_quality (
  ccn VARCHAR(10) NOT NULL,
  measure_code VARCHAR(20) NOT NULL,
  measure_description VARCHAR(500),
  resident_type VARCHAR(50),
  source_dataset VARCHAR(50),
  observed_score DECIMAL(12,4),
  expected_score DECIMAL(12,4),
  adjusted_score DECIMAL(12,4),
  measure_period VARCHAR(50),
  processing_date DATE,
  load_ts TIMESTAMP DEFAULT GETDATE(),
  FOREIGN KEY (ccn) REFERENCES cms.dim_facility (ccn)
) DISTKEY (ccn) SORTKEY (ccn, measure_code);

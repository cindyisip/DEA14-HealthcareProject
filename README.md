# Healthcare staffing metrics pipeline

Data Engineering Academy project 14 (DEA14).

An AWS pipeline that loads nursing home data from the Centers for Medicare and Medicaid Services (CMS) and reports on nurse staffing, occupancy and quality of care by facility and state.

## Data flow

1. **Google Drive to Amazon S3:** a Glue Python shell job copies the source CSV files to S3. It compares checksums and skips files that have not changed.
2. **Amazon S3 to Redshift Serverless:** a Glue Spark job cleans three CMS files, writes rows that fail a check to a quarantine folder in S3, and loads the star schema. Each run is a full reload.
3. **Redshift Serverless to QuickSight:** a QuickSight dashboard shows the results.

## Orchestration

A daily AWS Glue workflow runs the two Glue jobs in order. The second job starts only if the first one succeeds. AWS Step Functions is not used.

## Star schema

The tables are in the `cms` schema of the `dea14` database.

| Table | One row for each |
| --- | --- |
| `dim_state` | State |
| `dim_date` | Calendar day |
| `dim_facility` | Facility, with its state, ownership type, certified beds and ratings |
| `fact_daily_staffing` | Facility and day, with nurse hours and resident count |
| `fact_quality` | Facility and quality measure |

## Files

| File | Purpose |
| --- | --- |
| `glue/dea14_glue_ingest_01.py` | Glue job 1 (Python shell): copies the CSV files from Google Drive to S3 |
| `glue/dea14_glue_transform_01.py` | Glue job 2 (Spark): cleans the data and loads the Redshift tables |
| `sql/01_star_schema.sql` | Creates the `cms` schema and its five tables |
| `sql/02_checks_and_metrics.sql` | Row counts, occupancy, quality measures and rehospitalization queries |
| `sql/03_verify_staffing_metrics_redshift.sql` | Queries to check the Redshift tables, including Missouri against North Dakota, Bear Mountain and Sylvia Thompson |
| `sql/04_verify_raw_cms_files_athena.sql` | Queries to check the source CMS files in Athena, before any cleaning |

## Configuration

Bucket, folder, connection and role values are passed to the Glue jobs as job parameters, which are listed at the top of each script. The Google service account key is stored in AWS Secrets Manager. No credentials are stored in this repository.

# Healthcare staffing metrics pipeline

Data Engineering Academy project 14 (DEA14).

An AWS pipeline that loads nursing home data from the Centers for Medicare and Medicaid Services (CMS) and reports on nurse staffing, occupancy and quality of care by facility and state.

## Architecture

![Pipeline architecture: Google Drive, Glue, S3, Glue, Redshift Serverless and QuickSight, run by a daily Glue workflow](images/architecture.png)

The red dashed lines show the daily Glue workflow. CloudWatch keeps the logs from the Glue jobs.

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

## Dashboard

The QuickSight dashboard has 7 charts. The staffing data covers April 1 to June 30, 2024.

### Chart 1: Average nurse hours per resident day

The average is 3.84 nurse hours per resident day.

![Chart 1](images/chart_1_average_nurse_hours.png)

### Chart 2: Nurse hours per resident day by state

Alaska is highest (6.67) and Missouri is lowest (3.36).

The 11 highest states:

![Chart 2, highest states](images/chart_2_nurse_hours_by_state_highest.png)

The 11 lowest states:

![Chart 2, lowest states](images/chart_2_nurse_hours_by_state.png)

### Chart 3: Nurse hours per resident day by ownership type

State government facilities are highest (5.14) and for-profit partnerships are lowest (3.64). The screenshot shows the 10 lowest types.

![Chart 3](images/chart_3_nurse_hours_by_ownership.png)

### Chart 4: Daily nurse hours

Nurses work about 4.8 million hours on a weekday and 3.9 million on a weekend day, about 18% lower.

![Chart 4](images/chart_4_daily_nurse_hours.png)

### Chart 5: Occupancy rate by state

Occupancy is residents divided by certified beds. It is 77.8% overall, from about 61% in Montana to about 90% in North Dakota.

![Chart 5](images/chart_5_occupancy_by_state.png)

### Chart 6: Rehospitalization rate and nurse hours by state

Louisiana has the highest rehospitalization rate and Wyoming has the lowest. The rates cover April 1, 2023 to March 31, 2024, before the staffing data, so the chart shows a comparison and not a cause.

![Chart 6](images/chart_6_rehospitalization_vs_nurse_hours.png)

### Chart 7: 10 lowest-staffed facilities

These facilities average 1.19 to 1.59 nurse hours per resident day.

![Chart 7, facilities 1 to 9](images/chart_7_lowest_staffed_facilities.png)

Scrolled down to the 10th facility:

![Chart 7, facilities 2 to 10](images/chart_7_lowest_staffed_facilities_other_end.png)

The chart leaves out days below 1 nurse hour per resident, and facilities with fewer than 80 of the 91 days of usable data, because some source records are not realistic. Two examples:

| Facility | What the CMS file shows | Why it is not realistic | Queries |
| --- | --- | --- | --- |
| Bear Mountain | 0 nurse hours on 87 of 91 days, with about 134 residents | A facility with residents cannot run without nurses, so the hours were most likely not reported | [CHECK 9](sql/03_verify_staffing_metrics_redshift.sql#L198), [CHECK 10](sql/03_verify_staffing_metrics_redshift.sql#L221), [RAW CHECK 2](sql/04_verify_raw_cms_files_athena.sql#L22) |
| Sylvia Thompson | Resident counts in the millions on some days | The count is far above its certified beds and pushes nurse hours per resident day close to 0 | [CHECK 11](sql/03_verify_staffing_metrics_redshift.sql#L243), [RAW CHECK 4](sql/04_verify_raw_cms_files_athena.sql#L68) |

The CHECK queries read the Redshift tables. The RAW CHECK queries read the original CMS files in Athena, to confirm that the values come from the source and not from the transform job.

## Verification queries

Each query states its purpose and expected result in its comments. All of them only read data.

| Query | What it verifies |
| --- | --- |
| [CHECK 1](sql/03_verify_staffing_metrics_redshift.sql#L12) | Row counts of the five tables |
| [CHECK 2](sql/03_verify_staffing_metrics_redshift.sql#L26) and [CHECK 3](sql/03_verify_staffing_metrics_redshift.sql#L49) | Occupancy, overall and by state (Chart 5) |
| [CHECK 4](sql/03_verify_staffing_metrics_redshift.sql#L69) and [CHECK 5](sql/03_verify_staffing_metrics_redshift.sql#L89) | Rehospitalization measure, and its comparison with nurse hours (Chart 6) |
| [CHECK 6](sql/03_verify_staffing_metrics_redshift.sql#L121) and [CHECK 7](sql/03_verify_staffing_metrics_redshift.sql#L146) | Lowest-staffed facilities, before and after the two filters (Chart 7) |
| [CHECK 8](sql/03_verify_staffing_metrics_redshift.sql#L166) | Missouri compared with North Dakota (Charts 2 and 5) |
| [CHECK 9](sql/03_verify_staffing_metrics_redshift.sql#L198) and [CHECK 10](sql/03_verify_staffing_metrics_redshift.sql#L221) | Bear Mountain, days with zero nurse hours |
| [CHECK 11](sql/03_verify_staffing_metrics_redshift.sql#L243) | Sylvia Thompson, resident counts in the millions |
| [CHECK 12](sql/03_verify_staffing_metrics_redshift.sql#L265) and [CHECK 13](sql/03_verify_staffing_metrics_redshift.sql#L286) | Other facilities with unrealistic resident counts, and their effect on occupancy |
| [RAW CHECK 1](sql/04_verify_raw_cms_files_athena.sql#L13) to [RAW CHECK 4](sql/04_verify_raw_cms_files_athena.sql#L68) | The original CMS files: crawler row count, zero-hour days, rehospitalization scores and resident counts |

## Files

| File | Purpose |
| --- | --- |
| `images/` | Architecture diagram and dashboard screenshots |
| `glue/dea14_glue_ingest_01.py` | Glue job 1 (Python shell): copies the CSV files from Google Drive to S3 |
| `glue/dea14_glue_transform_01.py` | Glue job 2 (Spark): cleans the data and loads the Redshift tables |
| `sql/01_star_schema.sql` | Creates the `cms` schema and its five tables |
| `sql/02_checks_and_metrics.sql` | Row counts, occupancy, quality measures and rehospitalization queries |
| `sql/03_verify_staffing_metrics_redshift.sql` | Queries to check the Redshift tables, including Missouri against North Dakota, Bear Mountain and Sylvia Thompson |
| `sql/04_verify_raw_cms_files_athena.sql` | Queries to check the source CMS files in Athena, before any cleaning |

## Configuration

Bucket, folder, connection and role values are passed to the Glue jobs as job parameters, which are listed at the top of each script. The Google service account key is stored in AWS Secrets Manager. No credentials are stored in this repository.

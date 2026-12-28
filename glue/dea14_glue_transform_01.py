"""
DEA14 Glue job 2 (transform-01): clean raw CMS CSVs, quarantine bad rows,
load the cms star schema in Redshift Serverless (database dea14).

Glue 6.0, Spark, Python 3. Full reload each run (each target table is
truncated before the load).

Job parameters (6, set on the Job details tab):
  --BUCKET               dea14-west1-dev-s3-cms-01
  --PBJ_PATH             raw/<PBJ daily nurse staffing folder>/
  --PROVIDER_PATH        raw/<NH_ProviderInfo folder>/
  --QUALITY_PATH         raw/<NH_QualityMsr_Claims folder>/
  --REDSHIFT_CONNECTION  name of the Glue JDBC connection to Redshift
  --REDSHIFT_IAM_ROLE    ARN of role dea14-west1-dev-iam-redshift-01
(--TempDir comes from the job's Temporary path setting.)

Column names are normalized on read: lower case, anything that is not a
letter or digit becomes "_" (e.g. "CMS Certification Number (CCN)" ->
"cms_certification_number_ccn"), so the script doesn't depend on the
crawler's names.
"""
import re
import sys

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

args = getResolvedOptions(sys.argv, [
    "JOB_NAME", "BUCKET", "PBJ_PATH", "PROVIDER_PATH", "QUALITY_PATH",
    "REDSHIFT_CONNECTION", "REDSHIFT_IAM_ROLE", "TempDir",
])

sc = SparkContext()
glue = GlueContext(sc)
spark = glue.spark_session
log = glue.get_logger()
job = Job(glue)
job.init(args["JOB_NAME"], args)

BUCKET = args["BUCKET"]
QUARANTINE = f"s3://{BUCKET}/quarantine/"
RS_DB = "dea14"


# ---------- helpers ----------
def s3(path: str) -> str:
    return f"s3://{BUCKET}/{path.lstrip('/')}"


def read_csv(path: str) -> DataFrame:
    df = (spark.read
          .option("header", "true")
          .option("quote", '"').option("escape", '"')
          .option("multiLine", "true")
          .option("encoding", "ISO-8859-1")
          .csv(s3(path)))
    for c in df.columns:
        new = re.sub(r"[^0-9a-z]+", "_", c.strip().lower()).strip("_")
        df = df.withColumnRenamed(c, new)
    log.info(f"read {path}: {df.count()} rows, columns {df.columns}")
    return df


def pick(df: DataFrame, *names):
    """First column that exists, else NULL (CMS renames columns now and then)."""
    for n in names:
        if n in df.columns:
            return F.col(n)
    log.warn(f"none of {names} found; using NULL")
    return F.lit(None).cast(T.StringType())


def clean_str(c):
    c = F.trim(c)
    return F.when(c == "", None).otherwise(c)


def num(c, t="decimal(12,4)"):
    return clean_str(F.regexp_replace(c, ",", "")).cast(t)


def ccn(c):
    # CCN is 6 characters; CSV readers sometimes drop leading zeros
    return F.lpad(clean_str(c), 6, "0")


def quarantine(df: DataFrame, reason_col: str, name: str) -> DataFrame:
    bad = df.filter(F.col(reason_col).isNotNull())
    n = bad.count()
    if n:
        (bad.withColumn("quarantined_at", F.current_timestamp())
            .coalesce(1).write.mode("overwrite").option("header", "true")
            .csv(f"{QUARANTINE}{name}/"))
    log.info(f"{name}: {n} rows quarantined")
    return df.filter(F.col(reason_col).isNull()).drop(reason_col)


def load(df: DataFrame, table: str):
    n = df.count()
    glue.write_dynamic_frame.from_jdbc_conf(
        frame=DynamicFrame.fromDF(df, glue, table),
        catalog_connection=args["REDSHIFT_CONNECTION"],
        connection_options={
            "database": RS_DB,
            "dbtable": f"cms.{table}",
            "preactions": f"TRUNCATE TABLE cms.{table};",
            "aws_iam_role": args["REDSHIFT_IAM_ROLE"],
        },
        redshift_tmp_dir=args["TempDir"],
    )
    log.info(f"loaded cms.{table}: {n} rows")


# ---------- dim_facility (NH_ProviderInfo) ----------
prov = read_csv(args["PROVIDER_PATH"])
fac = prov.select(
    ccn(pick(prov, "cms_certification_number_ccn", "provnum", "federal_provider_number")).alias("ccn"),
    clean_str(pick(prov, "provider_name", "provname")).alias("provider_name"),
    clean_str(pick(prov, "provider_address", "address")).alias("address"),
    clean_str(pick(prov, "city_town", "city")).alias("city"),
    F.upper(clean_str(pick(prov, "state"))).alias("state_code"),
    clean_str(pick(prov, "zip_code")).alias("zip_code"),
    clean_str(pick(prov, "county_parish", "county_name")).alias("county_name"),
    clean_str(pick(prov, "ownership_type")).alias("ownership_type"),
    num(pick(prov, "number_of_certified_beds"), "int").alias("certified_beds"),
    num(pick(prov, "average_number_of_residents_per_day"), "decimal(10,2)").alias("avg_residents_per_day"),
    num(pick(prov, "overall_rating"), "smallint").alias("overall_rating"),
    num(pick(prov, "health_inspection_rating"), "smallint").alias("health_inspection_rating"),
    num(pick(prov, "staffing_rating"), "smallint").alias("staffing_rating"),
    num(pick(prov, "qm_rating", "quality_rating"), "smallint").alias("quality_rating"),
)
fac = fac.withColumn("reject_reason",
    F.when(F.col("ccn").isNull(), "missing ccn")
     .when(F.length("state_code") != 2, "bad state code"))
fac = quarantine(fac, "reject_reason", "dim_facility")
fac = fac.dropDuplicates(["ccn"])

# ---------- dim_state ----------
STATES = {
 "AL":("Alabama","South"),"AK":("Alaska","West"),"AZ":("Arizona","West"),"AR":("Arkansas","South"),
 "CA":("California","West"),"CO":("Colorado","West"),"CT":("Connecticut","Northeast"),"DE":("Delaware","South"),
 "DC":("District of Columbia","South"),"FL":("Florida","South"),"GA":("Georgia","South"),"HI":("Hawaii","West"),
 "ID":("Idaho","West"),"IL":("Illinois","Midwest"),"IN":("Indiana","Midwest"),"IA":("Iowa","Midwest"),
 "KS":("Kansas","Midwest"),"KY":("Kentucky","South"),"LA":("Louisiana","South"),"ME":("Maine","Northeast"),
 "MD":("Maryland","South"),"MA":("Massachusetts","Northeast"),"MI":("Michigan","Midwest"),"MN":("Minnesota","Midwest"),
 "MS":("Mississippi","South"),"MO":("Missouri","Midwest"),"MT":("Montana","West"),"NE":("Nebraska","Midwest"),
 "NV":("Nevada","West"),"NH":("New Hampshire","Northeast"),"NJ":("New Jersey","Northeast"),"NM":("New Mexico","West"),
 "NY":("New York","Northeast"),"NC":("North Carolina","South"),"ND":("North Dakota","Midwest"),"OH":("Ohio","Midwest"),
 "OK":("Oklahoma","South"),"OR":("Oregon","West"),"PA":("Pennsylvania","Northeast"),"RI":("Rhode Island","Northeast"),
 "SC":("South Carolina","South"),"SD":("South Dakota","Midwest"),"TN":("Tennessee","South"),"TX":("Texas","South"),
 "UT":("Utah","West"),"VT":("Vermont","Northeast"),"VA":("Virginia","South"),"WA":("Washington","West"),
 "WV":("West Virginia","South"),"WI":("Wisconsin","Midwest"),"WY":("Wyoming","West"),
 "PR":("Puerto Rico","Territory"),"GU":("Guam","Territory"),"VI":("U.S. Virgin Islands","Territory"),
 "AS":("American Samoa","Territory"),"MP":("Northern Mariana Islands","Territory"),
}
state_ref = spark.createDataFrame([(k, v[0], v[1]) for k, v in STATES.items()],
                                  ["state_code", "state_name", "census_region"])

# ---------- fact_daily_staffing (PBJ daily nurse staffing) ----------
pbj = read_csv(args["PBJ_PATH"])
H = {  # target column -> PBJ source column (hours)
    "hrs_rndon": "hrs_rndon", "hrs_rnadmin": "hrs_rnadmin", "hrs_rn": "hrs_rn",
    "hrs_lpnadmin": "hrs_lpnadmin", "hrs_lpn": "hrs_lpn", "hrs_cna": "hrs_cna",
    "hrs_natrn": "hrs_natrn", "hrs_medaide": "hrs_medaide",
}
sel = [
    ccn(pick(pbj, "provnum")).alias("ccn"),
    F.to_date(clean_str(pick(pbj, "workdate")), "yyyyMMdd").alias("work_date"),
    F.upper(clean_str(pick(pbj, "state"))).alias("state_code"),
    num(pick(pbj, "mdscensus"), "int").alias("mds_census"),
]
sel += [F.coalesce(num(pick(pbj, src), "decimal(10,2)"), F.lit(0)).cast("decimal(10,2)").alias(tgt)
        for tgt, src in H.items()]
sel += [F.coalesce(num(pick(pbj, f"{src}_emp"), "decimal(10,2)"), F.lit(0)).alias(f"{tgt}_emp")
        for tgt, src in H.items()]
sel += [F.coalesce(num(pick(pbj, f"{src}_ctr"), "decimal(10,2)"), F.lit(0)).alias(f"{tgt}_ctr")
        for tgt, src in H.items()]
st = pbj.select(*sel)

any_negative = None
for t in H:
    cond = F.col(t) < 0
    any_negative = cond if any_negative is None else (any_negative | cond)

st = st.withColumn("reject_reason",
    F.when(F.col("ccn").isNull(), "missing ccn")
     .when(F.col("work_date").isNull(), "bad or missing workdate")
     .when(F.col("mds_census").isNull(), "missing census")
     .when(F.col("mds_census") < 0, "negative census")
     .when(any_negative, "negative hours"))
st = quarantine(st, "reject_reason", "fact_daily_staffing")

st = (st
    .withColumn("total_nurse_hrs", sum(F.col(t) for t in H).cast("decimal(12,2)"))
    .withColumn("total_emp_hrs", sum(F.col(f"{t}_emp") for t in H).cast("decimal(12,2)"))
    .withColumn("total_ctr_hrs", sum(F.col(f"{t}_ctr") for t in H).cast("decimal(12,2)"))
    .withColumn("hprd_total",
        F.when(F.col("mds_census") > 0, F.col("total_nurse_hrs") / F.col("mds_census"))
         .cast("decimal(8,3)"))
    .withColumn("date_key", F.date_format("work_date", "yyyyMMdd").cast("int"))
    .dropDuplicates(["ccn", "date_key"]))

# facilities that appear in staffing but not in provider info get a stub row,
# so every fact row has a facility
missing_fac = (st.select("ccn", "state_code").dropDuplicates(["ccn"])
                 .join(fac.select("ccn"), "ccn", "left_anti"))
fac = fac.unionByName(missing_fac, allowMissingColumns=True)

# ---------- dim_date ----------
dates = st.select("work_date").distinct()
dim_date = dates.select(
    F.date_format("work_date", "yyyyMMdd").cast("int").alias("date_key"),
    F.col("work_date").alias("full_date"),
    F.year("work_date").cast("smallint").alias("year_num"),
    F.quarter("work_date").cast("smallint").alias("quarter_num"),
    F.month("work_date").cast("smallint").alias("month_num"),
    F.date_format("work_date", "MMMM").alias("month_name"),
    F.dayofmonth("work_date").cast("smallint").alias("day_of_month"),
    F.dayofweek("work_date").cast("smallint").alias("day_of_week"),  # 1 = Sunday
    F.date_format("work_date", "EEEE").alias("day_name"),
    F.dayofweek("work_date").isin(1, 7).alias("is_weekend"),
)

# ---------- fact_quality (NH_QualityMsr_Claims) ----------
q = read_csv(args["QUALITY_PATH"])
fq = q.select(
    ccn(pick(q, "cms_certification_number_ccn", "federal_provider_number")).alias("ccn"),
    clean_str(pick(q, "measure_code")).alias("measure_code"),
    F.substring(clean_str(pick(q, "measure_description")), 1, 500).alias("measure_description"),
    clean_str(pick(q, "resident_type")).alias("resident_type"),
    F.lit("NH_QualityMsr_Claims").alias("source_dataset"),
    num(pick(q, "observed_score")).alias("observed_score"),
    num(pick(q, "expected_score")).alias("expected_score"),
    num(pick(q, "adjusted_score")).alias("adjusted_score"),
    clean_str(pick(q, "measure_period")).alias("measure_period"),
    F.coalesce(F.to_date(clean_str(pick(q, "processing_date")), "yyyy-MM-dd"),
               F.to_date(clean_str(pick(q, "processing_date")), "MM/dd/yyyy")).alias("processing_date"),
)
fq = fq.withColumn("reject_reason",
    F.when(F.col("ccn").isNull(), "missing ccn")
     .when(F.col("measure_code").isNull(), "missing measure code"))
fq = quarantine(fq, "reject_reason", "fact_quality")
fq = fq.join(fac.select("ccn"), "ccn", "left_semi")  # keep only known facilities

# ---------- load (dims first, then facts) ----------
used_states = fac.select("state_code").union(st.select("state_code")).distinct()
dim_state = used_states.join(state_ref, "state_code", "left").filter(F.col("state_code").isNotNull())

load(dim_state, "dim_state")
load(dim_date, "dim_date")
load(fac.select("ccn", "provider_name", "address", "city", "state_code", "zip_code",
                "county_name", "ownership_type", "certified_beds", "avg_residents_per_day",
                "overall_rating", "health_inspection_rating", "staffing_rating",
                "quality_rating"), "dim_facility")
load(st.select("ccn", "date_key", "state_code", "mds_census", *H.keys(),
               "total_nurse_hrs", "total_emp_hrs", "total_ctr_hrs", "hprd_total"),
     "fact_daily_staffing")
load(fq, "fact_quality")

job.commit()

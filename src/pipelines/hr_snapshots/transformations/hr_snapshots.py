import re

from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col, current_timestamp, array, array_compact, expr, lit, when
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType

LANDING_ROOT = spark.conf.get("landing_root")
SILVER_SCHEMA = spark.conf.get("silver_schema")

HR_SNAPSHOTS_DIR = f"{LANDING_ROOT}/hr_snapshots/"

# hr_snapshot_20261218.csv  ->  version "20261218"
HR_SNAPSHOT_FILE_PATTERN = r"^hr_snapshot_([0-9]{8})\.csv$"

# Shared by bronze and the snapshot function, so both read the files the same way.
hr_snapshot_schema = StructType([
    StructField("snapshot_date", DateType(), nullable=True),
    StructField("employee_id", StringType(), nullable=True),
    StructField("first_name", StringType(), nullable=True),
    StructField("last_name", StringType(), nullable=True),
    StructField("email", StringType(), nullable=True),
    StructField("grade", StringType(), nullable=True),
    StructField("region", StringType(), nullable=True),
    StructField("practice", StringType(), nullable=True),
    StructField("manager_id", StringType(), nullable=True),
    StructField("employment_type", StringType(), nullable=True),
    StructField("day_rate", IntegerType(), nullable=True),
    StructField("status", StringType(), nullable=True),
    StructField("start_date", DateType(), nullable=True),
    StructField("end_date", DateType(), nullable=True),
    StructField("_rescued_data", StringType(), nullable=True)
])

# Attribute rules for an HR row. They warn and copy failing rows to quarantine, but never
# drop: in a snapshot flow a missing row means "employee deleted", so a dropped row would
# wrongly close that employee's history. Key rules are enforced in next_hr_snapshot instead.
hr_snapshot_rules = {
    "valid_grade": "coalesce((grade IN ('Analyst', 'Consultant', 'Senior Consultant', 'Manager', 'Senior Manager', 'Director')), false)",
    "valid_region": "coalesce((region IN ('London', 'Manchester', 'Edinburgh', 'Dublin')), false)",
    "valid_practice": "coalesce((practice IN ('Data Engineering', 'Data Science & AI', 'Analytics & BI', 'Cloud Platform')), false)",
    "valid_status": "coalesce((status IN ('active', 'leaver')), false)",
    "valid_employment_type": "coalesce((employment_type IN ('permanent', 'contractor')), false)",
    "contractor_has_day_rate": "coalesce((employment_type <> 'contractor' OR day_rate > 0), false)",
    "leaver_has_end_date": "coalesce((status <> 'leaver' OR end_date IS NOT NULL), false)",
    "snapshot_date_matches_file": "coalesce((date_format(snapshot_date, 'yyyyMMdd') = regexp_extract(_source_file_name, '^hr_snapshot_([0-9]{8})', 1)), false)",
    "fully_parsed": "coalesce((_rescued_data IS NULL), false)",
}

# A row is quarantined when it fails at least one rule.
hr_snapshot_quarantine_filter = "NOT (" + " AND ".join(hr_snapshot_rules.values()) + ")"

# Names of the rules a row failed, e.g. ["valid_region"].
hr_snapshot_failed_rules = array_compact(array(*[
    when(~expr(rule), lit(name))
    for name, rule in hr_snapshot_rules.items()
]))


# --------------- 1. Bronze ---------------

@dp.table(
    name = "bronze_hr_snapshots",
    comment = "HR snapshots as delivered: one row per employee per snapshot file, all snapshots kept. Silver compares consecutive snapshots."
)
@dp.expect_all(hr_snapshot_rules)
def bronze_hr_snapshots():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", True)
        .option("pathGlobFilter", "hr_snapshot_*.csv")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(hr_snapshot_schema)
        .load(HR_SNAPSHOTS_DIR)
        .select(
            "*",
            col("_metadata.file_name").alias("_source_file_name"),
            col("_metadata.file_path").alias("_source_file_path"),
            current_timestamp().alias("_ingested_at")
        )
    )


# --------------- 2. Silver ---------------

def next_hr_snapshot(latest_version):
    """Return (snapshot DataFrame, version) for the oldest snapshot file newer than
    latest_version, or None when there is none. Called by the snapshot flow until it
    returns None, so all new files are applied in date order in one run.
    Fails the update if a snapshot has a missing or duplicated employee_id."""
    versions = {}
    for f in dbutils.fs.ls(HR_SNAPSHOTS_DIR):
        m = re.match(HR_SNAPSHOT_FILE_PATTERN, f.name)
        if m:
            versions[m.group(1)] = f.path

    newer = sorted(v for v in versions if latest_version is None or v > latest_version)
    if not newer:
        return None

    version = newer[0]
    snapshot = (
        spark.read.format("csv")
        .option("header", True)
        .schema(hr_snapshot_schema)
        .load(versions[version])
        .select(
            "*",
            col("_metadata.file_path").alias("_source_file_path"),
            current_timestamp().alias("_ingested_at")
        )
        .drop("_rescued_data")
    )

    bad_keys = (
        snapshot.where("employee_id IS NULL").count()
        + snapshot.groupBy("employee_id").count().where("count > 1").count()
    )
    if bad_keys > 0:
        raise ValueError(
            f"HR snapshot {version}: {bad_keys} missing or duplicated employee_id; fix the file, then rerun."
        )

    return (snapshot, version)


dp.create_streaming_table(
    name = f"{SILVER_SCHEMA}.silver_employees",
    comment = "Employee history (SCD2) from HR snapshots: one row per version, valid from __START_AT to __END_AT (snapshot versions, yyyyMMdd); current version where __END_AT IS NULL."
)

dp.create_auto_cdc_from_snapshot_flow(
    target = f"{SILVER_SCHEMA}.silver_employees",
    source = next_hr_snapshot,
    keys = ["employee_id"],
    stored_as_scd_type = 2,
    track_history_except_column_list = ["snapshot_date", "_source_file_path", "_ingested_at"]
)


# --------------- 3. Quarantine ---------------

@dp.table(
    name = f"{SILVER_SCHEMA}.quarantine_hr_snapshots",
    comment = "HR snapshot rows that failed one or more quality rules, with the rules they failed. A copy for follow-up: these rows still reach silver_employees. Fix the source file, then refresh."
)
def quarantine_hr_snapshots():
    return (
        spark.readStream.table("bronze_hr_snapshots")
        .where(hr_snapshot_quarantine_filter)
        .select(
            "*",
            hr_snapshot_failed_rules.alias("_failed_rules"),
            current_timestamp().alias("_quarantined_at")
        )
    )

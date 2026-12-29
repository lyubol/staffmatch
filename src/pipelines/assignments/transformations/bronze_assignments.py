from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp, array, array_compact, expr, lit, when
from pyspark.sql.types import *

LANDING_ROOT = spark.conf.get("landing_root")
SILVER_SCHEMA = spark.conf.get("silver_schema")

# --------------- 1. Bronze ---------------

bronze_assignments_schema = StructType([
    StructField("record_id", StringType(), nullable=True),
    StructField("employee_id", StringType(), nullable=True),
    StructField("type", StringType(), nullable=True),
    StructField("project_id", StringType(), nullable=True),
    StructField("project_name", StringType(), nullable=True),
    StructField("client", StringType(), nullable=True),
    StructField("role", StringType(), nullable=True),
    StructField("start_date", DateType(), nullable=True),
    StructField("end_date", DateType(), nullable=True),
    StructField("fte", DecimalType(3, 2), nullable=True),
    StructField("status", StringType(), nullable=True),
    StructField("updated_at", TimestampType(), nullable=True),
    StructField("_rescued_data", StringType(), nullable=True)
])

@dp.table(
    name = "bronze_assignments",
    comment = "This table contains raw data from the assignments files"
)
def bronze_assignments():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", True)
        .option("pathGlobFilter", "*.csv")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(bronze_assignments_schema)
        .load(f"{LANDING_ROOT}/assignments/")
        .select(
            "record_id",
            "employee_id",
            "type",
            "project_id",
            "project_name",
            "client",
            "role",
            "start_date",
            "end_date",
            "fte",
            "status",
            "updated_at",
            "_rescued_data",
            col("_metadata.file_path").alias("_source_file_path"),
            current_timestamp().alias("_ingested_at")
        )
    )

# --------------- 2. Silver ---------------

# Rules for a valid assignment row. Each is wrapped in coalesce(..., false) so it is always
# true or false, never NULL. Single source of truth: the clean view drops rows that fail any
# rule, and the quarantine table keeps exactly those rows.
assignments_clean_expectations = {
    "record_id_present": "coalesce((record_id IS NOT NULL), false)",
    "employee_id_present": "coalesce((employee_id IS NOT NULL), false)",
    "sequence_present": "coalesce((updated_at IS NOT NULL), false)",
    "valid_type": "coalesce((type IN ('assignment', 'leave')), false)",
    "valid_status": "coalesce((status IN ('planned', 'confirmed', 'cancelled')), false)",
    "valid_fte": "coalesce((fte BETWEEN 0.1 AND 1.0), false)",
    "valid_dates": "coalesce((end_date >= start_date), false)",
    "assignment_has_project": "coalesce((type = 'leave' OR project_id IS NOT NULL), false)",
    "fully_parsed": "coalesce((_rescued_data IS NULL), false)"
}

# A row is quarantined when it fails at least one rule.
assignments_quarantine_filter = "NOT (" + " AND ".join(assignments_clean_expectations.values()) + ")"

# Names of the rules a row failed, e.g. ["valid_fte", "fully_parsed"].
assignments_failed_rules = array_compact(array(*[
    when(~expr(rule), lit(name))
    for name, rule in assignments_clean_expectations.items()
]))

@dp.temporary_view(
    name = "assignments_clean",
    comment = "Assignments from bronze that pass the quality rules; input to the SCD2 flow."
)
@dp.expect_all_or_drop(assignments_clean_expectations)
def assignments_clean():
    return (
        spark.readStream.table("bronze_assignments")
        .select(
            "record_id",
            "employee_id",
            "type",
            "project_id",
            "project_name",
            "client",
            "role",
            "start_date",
            "end_date",
            "fte",
            "status",
            "updated_at",
            "_rescued_data",
            "_source_file_path"
        )
    )

dp.create_streaming_table(
    name = f"{SILVER_SCHEMA}.silver_assignments",
    comment = "SCD2 history of assignment and leave records: one row per version, valid from __START_AT to __END_AT; current version where __END_AT IS NULL."
)

dp.create_auto_cdc_flow(
    target = f"{SILVER_SCHEMA}.silver_assignments",
    source = "assignments_clean",
    keys = ["record_id"],
    sequence_by = "updated_at",
    stored_as_scd_type = 2,
    except_column_list = ["_rescued_data"]
)

# --------------- 3. Quarantine ---------------

@dp.table(
    name = f"{SILVER_SCHEMA}.quarantine_assignments",
    comment = "Assignment rows from bronze that failed one or more quality rules, with the rules they failed. Never edited by hand: fix the source file or the rules, then refresh."
)
def quarantine_assignments():
    return (
        spark.readStream.table("bronze_assignments")
        .where(assignments_quarantine_filter)
        .select(
            "record_id",
            "employee_id",
            "type",
            "project_id",
            "project_name",
            "client",
            "role",
            "start_date",
            "end_date",
            "fte",
            "status",
            "updated_at",
            "_rescued_data",
            "_source_file_path",
            "_ingested_at",
            assignments_failed_rules.alias("_failed_rules"),
            current_timestamp().alias("_quarantined_at")
        )
    )

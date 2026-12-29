from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp, array, array_compact, expr, lit, when, nullif, regexp_extract, to_date

LANDING_ROOT = spark.conf.get("landing_root")
SILVER_SCHEMA = spark.conf.get("silver_schema")


# --------------- 1. Bronze ---------------

@dp.table(
    name = "bronze_project_requests",
    comment = "Project requests as delivered: one row per text file, with the full text and the source file name."
)
def bronze_project_requests():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("wholetext", True)
        .option("pathGlobFilter", "request_*.txt")
        .load(f"{LANDING_ROOT}/project_requests/")
        .select(
            col("value").alias("request_text"),
            col("_metadata.file_name").alias("_source_file_name"),
            col("_metadata.file_path").alias("_source_file_path"),
            current_timestamp().alias("_ingested_at")
        )
    )


# --------------- 2. Silver ---------------

project_requests_clean_expectations = {
    "request_id_present": "coalesce((request_id IS NOT NULL), false)",
    "received_date_present": "coalesce((received_date IS NOT NULL), false)",
    "text_present": "coalesce((length(trim(request_text)) > 0), false)",
}

project_requests_quarantine_filter = "NOT (" + " AND ".join(project_requests_clean_expectations.values()) + ")"

project_requests_failed_rules = array_compact(array(*[
    when(~expr(rule), lit(name))
    for name, rule in project_requests_clean_expectations.items()
]))

# request_R001_20261208.txt  ->  request_id = "R001", received_date = 2026-12-08
REQUEST_FILE_PATTERN = r"^request_(R[0-9]{3})_([0-9]{8})\.txt$"

def parse_requests(df):
    return df.select(
        nullif(regexp_extract(col("_source_file_name"), REQUEST_FILE_PATTERN, 1), lit("")).alias("request_id"),
        to_date(nullif(regexp_extract(col("_source_file_name"), REQUEST_FILE_PATTERN, 2), lit("")), "yyyyMMdd").alias("received_date"),
        col("request_text"),
        col("_source_file_name"),
        col("_source_file_path"),
        col("_ingested_at"),
    )

@dp.temporary_view(
    name = "project_requests_clean",
    comment = "Project requests from bronze that pass the quality rules; input to the silver streaming table."
)
@dp.expect_all_or_drop(project_requests_clean_expectations)
def project_requests_clean():
    return parse_requests(spark.readStream.table("bronze_project_requests"))

@dp.table(
    name = f"{SILVER_SCHEMA}.silver_project_requests",
    comment = "Project requests that passed the quality rules: one row per request, with request ID and received date from the file name. Append-only."
)
def silver_project_requests():
    return spark.readStream.table("project_requests_clean")


# --------------- 3. Quarantine ---------------

@dp.table(
    name = f"{SILVER_SCHEMA}.quarantine_project_requests",
    comment = "Project request files that failed one or more quality rules, with the rules they failed. Never edited by hand: fix the source file or the rules, then refresh."
)
def quarantine_project_requests():
    return (
        parse_requests(spark.readStream.table("bronze_project_requests"))
        .where(project_requests_quarantine_filter)
        .select(
            "*",
            project_requests_failed_rules.alias("_failed_rules"),
            current_timestamp().alias("_quarantined_at"),
        )
    )
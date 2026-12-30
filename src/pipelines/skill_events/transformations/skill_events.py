from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col, current_timestamp, array, array_compact, expr, lit, when,
    nullif, regexp_extract, to_date, max, split, coalesce, count
)
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

LANDING_ROOT = spark.conf.get("landing_root")
SILVER_SCHEMA = spark.conf.get("silver_schema")


# --------------- 1. Bronze ---------------

# --------------- 1.1 Skill events ---------------

bronze_skill_events_schema = StructType([
    StructField("event_id", StringType(), nullable=True),
    StructField("employee_id", StringType(), nullable=True),
    StructField("skill", StringType(), nullable=True),
    StructField("level", IntegerType(), nullable=True),
    StructField("years", IntegerType(), nullable=True),
    StructField("op", StringType(), nullable=True),
    StructField("source", StringType(), nullable=True),
    StructField("event_ts", TimestampType(), nullable=True),
    StructField("_rescued_data", StringType(), nullable=True)
])

@dp.table(
    name = "bronze_skill_events",
    comment = "Skill events as delivered: one row per event (one line in a JSON Lines file), with lineage columns. Append-only; the newest event_ts per employee and skill wins in silver."
)
def bronze_skill_events():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("pathGlobFilter", "skill_events_*.jsonl")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(bronze_skill_events_schema)
        .load(f"{LANDING_ROOT}/skill_events/")
        .select(
            "event_id",
            "employee_id",
            "skill",
            "level",
            "years",
            "op",
            "source",
            "event_ts",
            "_rescued_data",
            col("_metadata.file_path").alias("_source_file_path"),
            current_timestamp().alias("_ingested_at")
        )
    )

# --------------- 1.2 Skills taxonomy ---------------

bronze_skills_taxonomy_schema = StructType([
    StructField("skill", StringType(), nullable=True),
    StructField("category", StringType(), nullable=True),
    StructField("synonyms", StringType(), nullable=True),
    StructField("_rescued_data", StringType(), nullable=True)
])

@dp.table(
    name = "bronze_skills_taxonomy",
    comment = "Skills taxonomy as delivered: one row per skill per version file, all versions kept. Silver keeps the newest version."
)
def bronze_skills_taxonomy():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", True)
        .option("pathGlobFilter", "skills_taxonomy_*.csv")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(bronze_skills_taxonomy_schema)
        .load(f"{LANDING_ROOT}/reference/")
        .select(
            "skill",
            "category",
            "synonyms",
            "_rescued_data",
            col("_metadata.file_name").alias("_source_file_name"),
            col("_metadata.file_path").alias("_source_file_path"),
            current_timestamp().alias("_ingested_at")
        )
    )


# --------------- 2. Silver ---------------

# --------------- 2.1 Skills taxonomy ---------------

# Required for every row of the newest taxonomy version. Any failure stops the update
# (expect_or_fail): a broken taxonomy would otherwise send every skill event to quarantine
# as an unknown skill, and a duplicated skill would match each of its events twice in the join.
skills_taxonomy_required = {
    "taxonomy_skill_present": "coalesce((skill IS NOT NULL AND length(trim(skill)) > 0), false)",
    "taxonomy_category_present": "coalesce((category IS NOT NULL), false)",
    "taxonomy_skill_unique": "coalesce((_skill_rows = 1), false)",
}

# skills_taxonomy_20261215.csv  ->  taxonomy_version = 2026-12-15
TAXONOMY_FILE_PATTERN = r"^skills_taxonomy_([0-9]{8})\.csv$"

@dp.materialized_view(
    name = f"{SILVER_SCHEMA}.silver_skills_taxonomy",
    comment = "Skills taxonomy, newest version only: one row per canonical skill with category and synonyms (array). Fails the update if a skill or category is missing."
)
@dp.expect_all_or_fail(skills_taxonomy_required)
def silver_skills_taxonomy():
    return (
        spark.read.table("bronze_skills_taxonomy")
        .withColumn(
            "taxonomy_version",
            to_date(nullif(regexp_extract(col("_source_file_name"), TAXONOMY_FILE_PATTERN, 1), lit("")), "yyyyMMdd")
        )
        .withColumn("_latest_version", max("taxonomy_version").over(Window.partitionBy()))
        .where(col("taxonomy_version") == col("_latest_version"))
        # Rows per skill within the newest version; checked by taxonomy_skill_unique.
        .withColumn("_skill_rows", count("*").over(Window.partitionBy("skill")))
        .select(
            "skill",
            "category",
            coalesce(split(col("synonyms"), r"\|"), array().cast("array<string>")).alias("synonyms"),
            "taxonomy_version",
            "_skill_rows",
            "_source_file_name",
            "_source_file_path",
            "_ingested_at"
        )
    )

# --------------- 2.2 Skills ---------------

# Rules for a valid skill event. Each is wrapped in coalesce(..., false) so it is always
# true or false, never NULL. Deletes carry no level or years, so those rules let them through.
# Single source of truth: the clean view drops rows that fail any rule, and the quarantine
# table keeps exactly those rows.
skill_events_clean_expectations = {
    "event_id_present": "coalesce((event_id IS NOT NULL), false)",
    "employee_id_present": "coalesce((employee_id IS NOT NULL), false)",
    "skill_present": "coalesce((skill IS NOT NULL), false)",
    "sequence_present": "coalesce((event_ts IS NOT NULL), false)",
    "valid_op": "coalesce((op IN ('upsert', 'delete')), false)",
    "valid_level": "coalesce((op = 'delete' OR level BETWEEN 1 AND 5), false)",
    "valid_years": "coalesce((op = 'delete' OR years >= 0), false)",
    "known_skill": "coalesce((skill_category IS NOT NULL), false)",
    "fully_parsed": "coalesce((_rescued_data IS NULL), false)",
}

# A row is quarantined when it fails at least one rule.
skill_events_quarantine_filter = "NOT (" + " AND ".join(skill_events_clean_expectations.values()) + ")"

# Names of the rules a row failed, e.g. ["known_skill"].
skill_events_failed_rules = array_compact(array(*[
    when(~expr(rule), lit(name))
    for name, rule in skill_events_clean_expectations.items()
]))

def enrich_skill_events(df):
    """Add skill_category from the current taxonomy. Left join, so unknown skills
    survive with skill_category NULL and fail the known_skill rule.
    Shared by the clean view and the quarantine table so both judge rows the same way."""
    taxonomy = (
        spark.read.table(f"{SILVER_SCHEMA}.silver_skills_taxonomy")
        .select("skill", col("category").alias("skill_category"))
    )
    return df.join(taxonomy, on="skill", how="left")

@dp.temporary_view(
    name = "skill_events_clean",
    comment = "Skill events from bronze that pass the quality rules, with the skill category; input to the SCD1 flow."
)
@dp.expect_all_or_drop(skill_events_clean_expectations)
def skill_events_clean():
    return enrich_skill_events(spark.readStream.table("bronze_skill_events"))

dp.create_streaming_table(
    name = f"{SILVER_SCHEMA}.silver_skills",
    comment = "Current skills per employee (SCD1): one row per employee and skill with the latest level and years. The newest event_ts wins, even if it arrives late; deleted skills are removed."
)

dp.create_auto_cdc_flow(
    target = f"{SILVER_SCHEMA}.silver_skills",
    source = "skill_events_clean",
    keys = ["employee_id", "skill"],
    sequence_by = "event_ts",
    apply_as_deletes = expr("op = 'delete'"),
    stored_as_scd_type = 1,
    except_column_list = ["op", "_rescued_data"]
)


# --------------- 3. Quarantine ---------------

@dp.table(
    name = f"{SILVER_SCHEMA}.quarantine_skill_events",
    comment = "Skill events from bronze that failed one or more quality rules, with the rules they failed. Never edited by hand: fix the source file or the rules, then refresh."
)
def quarantine_skill_events():
    return (
        enrich_skill_events(spark.readStream.table("bronze_skill_events"))
        .where(skill_events_quarantine_filter)
        .select(
            "*",
            skill_events_failed_rules.alias("_failed_rules"),
            current_timestamp().alias("_quarantined_at")
        )
    )
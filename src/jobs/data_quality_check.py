# Databricks notebook source
# MAGIC %md
# MAGIC # Data quality check
# MAGIC
# MAGIC Last task of the `staffmatch_ingestion` job. Runs after the entity pipelines and fails the
# MAGIC job run if any check fails, so a red run means "look at the data before using it".
# MAGIC
# MAGIC Parameters (job parameters, read as widgets): `catalog`, `bronze_schema`, `silver_schema`, `gold_schema`.

# COMMAND ----------

dbutils.widgets.text("catalog", "staffmatch_dev")
dbutils.widgets.text("bronze_schema", "")
dbutils.widgets.text("silver_schema", "")
dbutils.widgets.text("gold_schema", "")

CATALOG = dbutils.widgets.get("catalog")
BRONZE = f"{CATALOG}.{dbutils.widgets.get('bronze_schema')}"
SILVER = f"{CATALOG}.{dbutils.widgets.get('silver_schema')}"
GOLD = f"{CATALOG}.{dbutils.widgets.get('gold_schema')}"

if not all(dbutils.widgets.get(w) for w in ("bronze_schema", "silver_schema", "gold_schema")):
    raise ValueError("Set the job parameters bronze_schema, silver_schema and gold_schema.")

print(f"Checking {BRONZE}, {SILVER} and {GOLD}")

# COMMAND ----------

# Each check is a name and a SQL query that returns one number: the count of problems.
# A check passes when that number is 0.
checks = {
    # Quarantine tables must be empty: any row means a source file broke a rule.
    "quarantine_assignments empty": f"SELECT count(*) FROM {SILVER}.quarantine_assignments",
    "quarantine_project_requests empty": f"SELECT count(*) FROM {SILVER}.quarantine_project_requests",
    "quarantine_skill_events empty": f"SELECT count(*) FROM {SILVER}.quarantine_skill_events",
    "quarantine_hr_snapshots empty": f"SELECT count(*) FROM {SILVER}.quarantine_hr_snapshots",
    "quarantine_cv_files empty": f"SELECT count(*) FROM {SILVER}.quarantine_cv_files",
    "quarantine_cv_profile empty": f"SELECT count(*) FROM {SILVER}.quarantine_cv_profile",

    # Silver tables must not be empty: an empty table means a pipeline read nothing.
    "silver_assignments has rows": f"SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM {SILVER}.silver_assignments",
    "silver_project_requests has rows": f"SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM {SILVER}.silver_project_requests",
    "silver_skills has rows": f"SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM {SILVER}.silver_skills",
    "silver_employees has rows": f"SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM {SILVER}.silver_employees",
    "silver_cv_skills has rows": f"SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM {SILVER}.silver_cv_skills",

    # SCD2 tables: exactly one current version per key.
    "one current version per employee": f"""
        SELECT count(*) FROM (
            SELECT employee_id FROM {SILVER}.silver_employees
            WHERE __END_AT IS NULL GROUP BY employee_id HAVING count(*) > 1)""",
    "one current CV per employee": f"""
        SELECT count(*) FROM (
            SELECT employee_id FROM {SILVER}.silver_cv_versions
            WHERE __END_AT IS NULL GROUP BY employee_id HAVING count(*) > 1)""",
    "one current version per assignment": f"""
        SELECT count(*) FROM (
            SELECT record_id FROM {SILVER}.silver_assignments
            WHERE __END_AT IS NULL GROUP BY record_id HAVING count(*) > 1)""",

    # Across pipelines: skills and assignments must belong to a known employee.
    "skills belong to known employees": f"""
        SELECT count(*) FROM {SILVER}.silver_skills s
        LEFT ANTI JOIN (SELECT employee_id FROM {SILVER}.silver_employees WHERE __END_AT IS NULL) e
        USING (employee_id)""",
    "CVs belong to known employees": f"""
        SELECT count(*) FROM (SELECT * FROM {SILVER}.silver_cv_versions WHERE __END_AT IS NULL) c
        LEFT ANTI JOIN (SELECT employee_id FROM {SILVER}.silver_employees WHERE __END_AT IS NULL) e
        USING (employee_id)""",
    # CV skills the lookup could not place in the taxonomy: a few are normal, many mean the
    # model or the taxonomy drifted. Fails above 2% of all extracted skills.
    "CV skills mostly matched to the taxonomy": f"""
        SELECT CASE WHEN count_if(NOT matched) > 0.02 * count(*) THEN count_if(NOT matched) ELSE 0 END
        FROM {SILVER}.silver_cv_skills""",
    # Gold: one row per current employee, and a full 26-week grid per employee.
    "gold_employee_360 one row per employee": f"""
        SELECT abs((SELECT count(*) FROM {GOLD}.gold_employee_360)
                 - (SELECT count(*) FROM {SILVER}.silver_employees WHERE __END_AT IS NULL))""",
    "gold_weekly_capacity has 26 weeks per employee": f"""
        SELECT count(*) FROM (SELECT employee_id FROM {GOLD}.gold_weekly_capacity
                              GROUP BY employee_id HAVING count(DISTINCT week_start) <> 26)""",
    "available_fte between 0 and 1": f"""
        SELECT count(*) FROM {GOLD}.gold_weekly_capacity WHERE available_fte < 0 OR available_fte > 1""",
    "assignments belong to known employees": f"""
        SELECT count(*) FROM (SELECT * FROM {SILVER}.silver_assignments WHERE __END_AT IS NULL) a
        LEFT ANTI JOIN (SELECT employee_id FROM {SILVER}.silver_employees WHERE __END_AT IS NULL) e
        USING (employee_id)""",
}

# COMMAND ----------

results = {name: spark.sql(query).first()[0] for name, query in checks.items()}

for name, problems in results.items():
    print(f"{'PASS' if problems == 0 else 'FAIL'}  {name}: {problems}")

failed = {name: problems for name, problems in results.items() if problems != 0}
if failed:
    raise AssertionError(f"{len(failed)} data quality check(s) failed: {failed}")

print(f"All {len(results)} checks passed.")

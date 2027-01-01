# Databricks notebook source
# MAGIC %md
# MAGIC # Metric views and gold tags
# MAGIC
# MAGIC Creates or replaces the metric views on the gold tables, and sets the gold tables' tags. Run by the `ingestion` job after
# MAGIC the gold pipeline and before the data quality check; safe to re-run (CREATE OR REPLACE).
# MAGIC Metric views are not bundle resources, so this task is how they get into every target.
# MAGIC
# MAGIC Parameters (job parameters, read as widgets): `catalog`, `gold_schema`.

# COMMAND ----------

dbutils.widgets.text("catalog", "staffmatch_dev")
dbutils.widgets.text("gold_schema", "")

CATALOG = dbutils.widgets.get("catalog")
GOLD_SCHEMA = dbutils.widgets.get("gold_schema")
if not GOLD_SCHEMA:
    raise ValueError("Set the job parameter gold_schema.")

GOLD = f"{CATALOG}.{GOLD_SCHEMA}"
print(f"Creating metric views in {GOLD}")

# COMMAND ----------

# Capacity metrics: one row per employee per week in the source, so every measure is in
# person-weeks. Skills are deliberately not a dimension: a person has many skills, so a skill
# join would count each person's capacity once per skill (use gold_skill_supply instead).
CAPACITY_METRICS_YAML = f"""
version: 1.1
comment: Weekly staffing capacity for the next 26 weeks, one row per employee per week. Use for free capacity, utilisation and bench questions by region, grade, practice and week.
source: {GOLD}.gold_weekly_capacity
dimensions:
  - name: week_start
    expr: week_start
    comment: Monday of the week.
    synonyms: ["week", "week starting"]
  - name: region
    expr: region
    comment: Office region of the employee (London, Manchester, Edinburgh, Dublin).
    synonyms: ["office", "location"]
  - name: grade
    expr: grade
    comment: Grade, from Analyst up to Director.
    synonyms: ["level", "seniority"]
  - name: practice
    expr: practice
    comment: Practice the employee belongs to.
    synonyms: ["team", "capability"]
  - name: employment_type
    expr: employment_type
    comment: permanent or contractor.
    synonyms: ["contract type"]
measures:
  - name: available_fte
    expr: SUM(available_fte)
    comment: Free capacity in FTE-weeks (1 = one person free for a whole week).
    synonyms: ["free capacity", "availability", "spare capacity"]
  - name: allocated_fte
    expr: SUM(allocated_fte)
    comment: Booked capacity in FTE-weeks, confirmed plus planned assignments.
    synonyms: ["booked capacity", "allocation"]
  - name: planned_fte
    expr: SUM(planned_fte)
    comment: The planned (not yet confirmed) part of allocated_fte.
    synonyms: ["pipeline", "tentative bookings"]
  - name: leave_fte
    expr: SUM(leave_fte)
    comment: Capacity lost to leave, in FTE-weeks.
    synonyms: ["holiday", "absence"]
  - name: utilisation
    expr: SUM(allocated_fte) / SUM(CASE WHEN employed THEN 1 ELSE 0 END)
    comment: Share of employed person-weeks that are booked.
    synonyms: ["utilization", "booked rate"]
  - name: bench_rate
    expr: SUM(CASE WHEN employed AND available_fte >= 0.8 THEN 1 ELSE 0 END) / SUM(CASE WHEN employed THEN 1 ELSE 0 END)
    comment: Share of employed person-weeks that are mostly unassigned (at least 0.8 FTE free).
    synonyms: ["bench", "on the bench", "unassigned rate"]
  - name: employees
    expr: COUNT(DISTINCT CASE WHEN employed THEN employee_id END)
    comment: Number of employed people.
    synonyms: ["headcount", "people"]
"""

spark.sql(f"""
CREATE OR REPLACE VIEW {GOLD}.capacity_metrics
WITH METRICS
LANGUAGE YAML
AS $$
{CAPACITY_METRICS_YAML}
$$
""")

# COMMAND ----------

# Smoke test: fails the task if the view cannot be queried.
spark.sql(f"SELECT MEASURE(available_fte) AS available_fte FROM {GOLD}.capacity_metrics").show()
print("capacity_metrics created and queryable.")

# COMMAND ----------

# Tags on the gold tables. Set on every run, so they come back after a full refresh.
GOLD_TABLES = ["gold_employee_360", "gold_weekly_capacity", "gold_skill_conflicts", "gold_skill_supply"]

for table in GOLD_TABLES:
    spark.sql(f"ALTER TABLE {GOLD}.{table} SET TAGS ('domain' = 'staffing', 'layer' = 'gold')")

# Personal data and confidential pay, so access and masking can be decided per column later.
for column in ["first_name", "last_name", "email"]:
    spark.sql(f"ALTER TABLE {GOLD}.gold_employee_360 ALTER COLUMN {column} SET TAGS ('pii' = 'true')")
spark.sql(f"ALTER TABLE {GOLD}.gold_employee_360 ALTER COLUMN day_rate SET TAGS ('sensitivity' = 'confidential')")

print("Tags set on", ", ".join(GOLD_TABLES))

from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col, lit, when, coalesce, greatest, least, datediff, date_add, date_trunc, to_date,
    current_date, sequence, explode, expr, sum as sum_, max as max_, avg, count, countDistinct,
    collect_list, collect_set, struct, array_sort, size, round as round_
)

# Gold reads the silver tables of all entity pipelines (assignments, skill_events,
# hr_snapshots, cv_files). The ingestion job runs those pipelines first.
SILVER_SCHEMA = spark.conf.get("silver_schema")

# Planning horizon for capacity: 26 weeks from the Monday of the current week.
CAPACITY_WEEKS = 26

# Assignment statuses that count as allocated time. Planned work is likely to happen, so
# treating it as free would overbook people; it is also shown separately (planned_fte).
ALLOCATED_STATUSES = ("confirmed", "planned")


def silver(name):
    """Batch read of a silver table from another pipeline (materialized views recompute from it)."""
    return spark.read.table(f"{SILVER_SCHEMA}.{name}")


def current_employees():
    """Current version of every employee (SCD2: __END_AT IS NULL), leavers included."""
    return silver("silver_employees").where("__END_AT IS NULL")


def current_cv_skills():
    """Taxonomy-matched skills from each employee's current CV version."""
    current_cv = silver("silver_cv_versions").where("__END_AT IS NULL").select("employee_id", "cv_date", "version")
    return (
        silver("silver_cv_skills").where("matched")
        .join(current_cv, ["employee_id", "cv_date", "version"])
        .groupBy("employee_id", col("canonical_skill").alias("skill"))
        .agg(max_("years").alias("cv_years"), max_("as_written").alias("cv_as_written"), max_("cv_date").alias("cv_date"))
    )


# --------------- 1. Employee 360 ---------------

@dp.materialized_view(
    name = "gold_employee_360",
    comment = "One row per employee (current HR record, leavers included): HR attributes, HR skills, skills from the current CV, current CV profile and the assignments active today. The single place to look up a person.",
    schema = """
        employee_id STRING NOT NULL COMMENT 'Employee ID, e.g. E0042. Primary key.',
        first_name STRING COMMENT 'First name (personal data).',
        last_name STRING COMMENT 'Last name (personal data).',
        email STRING COMMENT 'Work email (personal data).',
        grade STRING COMMENT 'Current grade: Analyst, Consultant, Senior Consultant, Manager, Senior Manager, Director.',
        region STRING COMMENT 'Office region: London, Manchester, Edinburgh or Dublin.',
        practice STRING COMMENT 'Practice the employee belongs to.',
        manager_id STRING COMMENT 'Employee ID of the line manager; empty for directors.',
        employment_type STRING COMMENT 'permanent or contractor.',
        day_rate INT COMMENT 'Day rate in GBP, contractors only.',
        status STRING COMMENT 'active or leaver.',
        start_date DATE COMMENT 'Employment start date.',
        end_date DATE COMMENT 'Employment end date; empty unless leaving.',
        hr_record_since STRING COMMENT 'HR snapshot (yyyyMMdd) from which the current HR record is valid.',
        hr_skills ARRAY<STRUCT<skill: STRING, level: INT, years: INT, skill_category: STRING>> COMMENT 'Skills recorded by HR, with level 1 to 5 and years.',
        cv_skills ARRAY<STRUCT<skill: STRING, years: INT>> COMMENT 'Taxonomy skills found in the current CV; years only where the CV states them.',
        current_cv_date DATE COMMENT 'Date of the current CV version.',
        current_cv_version INT COMMENT 'Version of the current CV on that date.',
        cv_title STRING COMMENT 'Current job title according to the CV.',
        cv_total_years INT COMMENT 'Total years of experience according to the CV.',
        cv_certifications ARRAY<STRUCT<name: STRING, year: INT>> COMMENT 'Certifications listed in the current CV.',
        allocated_fte_today DECIMAL(4,2) COMMENT 'FTE booked on confirmed or planned assignments today.',
        active_assignments ARRAY<STRUCT<project_id: STRING, project_name: STRING, client: STRING, role: STRING, fte: DECIMAL(3,2), status: STRING, end_date: DATE>> COMMENT 'Assignments active today.',
        on_leave_today BOOLEAN COMMENT 'True if the employee is on leave today.',
        hr_skill_count INT COMMENT 'Number of HR skills.',
        cv_skill_count INT COMMENT 'Number of skills found in the current CV.',
        CONSTRAINT gold_employee_360_pk PRIMARY KEY (employee_id)
    """
)
def gold_employee_360():
    hr_skills = (
        silver("silver_skills")
        .groupBy("employee_id")
        .agg(array_sort(collect_list(struct("skill", "level", "years", "skill_category"))).alias("hr_skills"))
    )
    cv_skills = (
        current_cv_skills()
        .groupBy("employee_id")
        .agg(array_sort(collect_list(struct("skill", col("cv_years").alias("years")))).alias("cv_skills"))
    )
    current_cv = (
        silver("silver_cv_versions").where("__END_AT IS NULL")
        .join(silver("silver_cv_profile"), ["employee_id", "cv_date", "version"], "left")
        .select(
            "employee_id",
            col("cv_date").alias("current_cv_date"),
            col("version").alias("current_cv_version"),
            col("current_title").alias("cv_title"),
            col("total_years_experience").alias("cv_total_years"),
            col("certifications").alias("cv_certifications"),
        )
    )
    active_today = (
        silver("silver_assignments")
        .where("__END_AT IS NULL AND type = 'assignment' AND status IN ('confirmed', 'planned')")
        .where((col("start_date") <= current_date()) & (col("end_date") >= current_date()))
        .groupBy("employee_id")
        .agg(
            sum_("fte").alias("allocated_fte_today"),
            array_sort(collect_list(struct("project_id", "project_name", "client", "role", "fte", "status", "end_date")))
            .alias("active_assignments"),
        )
    )
    on_leave_today = (
        silver("silver_assignments")
        .where("__END_AT IS NULL AND type = 'leave' AND status <> 'cancelled'")
        .where((col("start_date") <= current_date()) & (col("end_date") >= current_date()))
        .select("employee_id").distinct().withColumn("on_leave_today", lit(True))
    )
    return (
        current_employees()
        .select(
            "employee_id", "first_name", "last_name", "email", "grade", "region", "practice", "manager_id",
            "employment_type", "day_rate", "status", "start_date", "end_date",
            col("__START_AT").alias("hr_record_since"),
        )
        .join(hr_skills, "employee_id", "left")
        .join(cv_skills, "employee_id", "left")
        .join(current_cv, "employee_id", "left")
        .join(active_today, "employee_id", "left")
        .join(on_leave_today, "employee_id", "left")
        .withColumn("allocated_fte_today", coalesce(col("allocated_fte_today"), lit(0)).cast("decimal(4,2)"))
        .withColumn("on_leave_today", coalesce(col("on_leave_today"), lit(False)))
        .withColumn("hr_skill_count", coalesce(size("hr_skills"), lit(0)))
        .withColumn("cv_skill_count", coalesce(size("cv_skills"), lit(0)))
    )


# --------------- 2. Weekly capacity ---------------

def overlap_workdays(start_col, end_col, week_start_col):
    """Working days (Monday to Friday) of the week that fall inside [start, end]."""
    week_end = date_add(week_start_col, 4)
    return greatest(lit(0), datediff(least(end_col, week_end), greatest(start_col, week_start_col)) + 1)


@dp.materialized_view(
    name = "gold_weekly_capacity",
    comment = "One row per employee per week for the next 26 weeks (from the Monday of the current week): allocated FTE (confirmed plus planned assignments), leave, available FTE and an overbooked flag (assignments alone above 1 FTE). Weeks are weighted by working days, so an assignment or leave covering 2 of 5 days counts 0.4 of its FTE. Not employed (before start or after end date) means 0 available.",
    schema = """
        employee_id STRING NOT NULL COMMENT 'Employee ID. Part of the primary key; references gold_employee_360.',
        week_start DATE NOT NULL COMMENT 'Monday of the week. Part of the primary key.',
        grade STRING COMMENT 'Current grade of the employee.',
        region STRING COMMENT 'Office region of the employee.',
        practice STRING COMMENT 'Practice of the employee.',
        employment_type STRING COMMENT 'permanent or contractor.',
        employed BOOLEAN COMMENT 'True if employed in this week (started and not yet left).',
        allocated_fte DECIMAL(4,2) COMMENT 'FTE booked this week: confirmed plus planned assignments, weighted by working days.',
        confirmed_fte DECIMAL(4,2) COMMENT 'Confirmed part of allocated_fte.',
        planned_fte DECIMAL(4,2) COMMENT 'Planned (not yet confirmed) part of allocated_fte.',
        leave_fte DECIMAL(4,2) COMMENT 'FTE lost to leave this week.',
        available_fte DECIMAL(4,2) COMMENT 'Free FTE: 1 minus allocated minus leave, at least 0; 0 when not employed.',
        overbooked BOOLEAN COMMENT 'True if assignments alone exceed 1 FTE.',
        CONSTRAINT gold_weekly_capacity_pk PRIMARY KEY (employee_id, week_start),
        CONSTRAINT gold_weekly_capacity_employee_fk FOREIGN KEY (employee_id) REFERENCES gold_employee_360
    """
)
def gold_weekly_capacity():
    weeks = spark.range(1).select(
        explode(sequence(
            to_date(date_trunc("week", current_date())),
            date_add(to_date(date_trunc("week", current_date())), 7 * (CAPACITY_WEEKS - 1)),
            expr("INTERVAL 7 DAYS"),
        )).alias("week_start")
    )
    # Employees come from gold_employee_360 (the current employees), not from silver directly.
    # That makes the dependency explicit, so Lakeflow builds gold_employee_360 and its primary
    # key first; the foreign key below needs that key to exist.
    people = spark.read.table("gold_employee_360").select(
        "employee_id", "grade", "region", "practice", "employment_type", "status", "start_date", "end_date"
    )
    grid = people.crossJoin(weeks)

    bookings = (
        silver("silver_assignments")
        .where("__END_AT IS NULL AND status <> 'cancelled'")
        .select("employee_id", "type", "status", "start_date", "end_date", "fte")
    )
    week_share = (
        grid.select("employee_id", "week_start")
        .join(bookings, "employee_id")
        .withColumn("share", col("fte") * overlap_workdays(col("start_date"), col("end_date"), col("week_start")) / 5)
        .groupBy("employee_id", "week_start")
        .agg(
            sum_(when((col("type") == "assignment") & col("status").isin(*ALLOCATED_STATUSES), col("share"))).alias("allocated_fte"),
            sum_(when((col("type") == "assignment") & (col("status") == "confirmed"), col("share"))).alias("confirmed_fte"),
            sum_(when((col("type") == "assignment") & (col("status") == "planned"), col("share"))).alias("planned_fte"),
            sum_(when(col("type") == "leave", col("share"))).alias("leave_fte"),
        )
    )
    employed = (
        (col("start_date") <= date_add(col("week_start"), 4))
        & (col("end_date").isNull() | (col("end_date") >= col("week_start")))
    )
    return (
        grid.join(week_share, ["employee_id", "week_start"], "left")
        .select(
            "employee_id", "week_start", "grade", "region", "practice", "employment_type",
            employed.alias("employed"),
            *[round_(coalesce(col(c), lit(0)), 2).cast("decimal(4,2)").alias(c)
              for c in ("allocated_fte", "confirmed_fte", "planned_fte", "leave_fte")],
        )
        .withColumn(
            "available_fte",
            when(col("employed"), greatest(lit(0), lit(1) - col("allocated_fte") - col("leave_fte")))
            .otherwise(lit(0)).cast("decimal(4,2)"),
        )
        # Work alone above 1 FTE. Leave during a project is normal and is not overbooking;
        # it already reduces available_fte.
        .withColumn("overbooked", col("allocated_fte") > 1)
    )


# --------------- 3. Skill conflicts ---------------

@dp.materialized_view(
    name = "gold_skill_conflicts",
    comment = "Skills where the current CV and HR disagree, one row per employee and skill: cv_only (the CV claims a skill HR has not recorded) or hr_only (HR records a skill the CV does not mention). Input for HR follow-up and a trust signal for matching.",
    schema = """
        employee_id STRING NOT NULL COMMENT 'Employee ID. Part of the primary key; references gold_employee_360.',
        skill STRING NOT NULL COMMENT 'Canonical skill name from the taxonomy. Part of the primary key.',
        conflict_type STRING COMMENT 'cv_only: the CV claims a skill HR has not recorded. hr_only: HR records a skill the CV does not mention.',
        hr_level INT COMMENT 'HR level 1 to 5; empty for cv_only.',
        hr_years INT COMMENT 'HR years of use; empty for cv_only.',
        cv_years INT COMMENT 'Years stated in the CV; empty for hr_only or when the CV gives none.',
        cv_as_written STRING COMMENT 'The CV wording for the skill; empty for hr_only.',
        cv_date DATE COMMENT 'Date of the CV version compared; empty for hr_only.',
        CONSTRAINT gold_skill_conflicts_pk PRIMARY KEY (employee_id, skill),
        CONSTRAINT gold_skill_conflicts_employee_fk FOREIGN KEY (employee_id) REFERENCES gold_employee_360
    """
)
def gold_skill_conflicts():
    hr = silver("silver_skills").select("employee_id", "skill", col("level").alias("hr_level"), col("years").alias("hr_years"))
    cv = current_cv_skills()
    return (
        hr.join(cv, ["employee_id", "skill"], "full_outer")
        .where(col("hr_level").isNull() | col("cv_date").isNull())
        # Only current employees, read from gold_employee_360: keeps the foreign key valid and
        # makes Lakeflow build gold_employee_360 (and its primary key) first.
        .join(spark.read.table("gold_employee_360").select("employee_id"), "employee_id", "left_semi")
        .select(
            "employee_id", "skill",
            when(col("hr_level").isNull(), lit("cv_only")).otherwise(lit("hr_only")).alias("conflict_type"),
            "hr_level", "hr_years", "cv_years", "cv_as_written", "cv_date",
        )
    )


# --------------- 4. Skill supply ---------------

@dp.materialized_view(
    name = "gold_skill_supply",
    comment = "One row per skill: active employees with the skill in HR, average level, and their free capacity over the next 4 weeks. Supply side of supply and demand; demand (skills asked for in project requests) is added when requests are extracted in Phase 6.",
    schema = """
        skill STRING NOT NULL COMMENT 'Canonical skill name from the taxonomy. Primary key.',
        skill_category STRING COMMENT 'Taxonomy category of the skill.',
        employees BIGINT COMMENT 'Active employees with this skill in HR.',
        employees_level_4_plus BIGINT COMMENT 'Active employees with this skill at level 4 or 5.',
        available_fte_next_4_weeks DECIMAL(15,2) COMMENT 'Sum of their average free FTE over the next 4 weeks.',
        employees_half_free_next_4_weeks BIGINT COMMENT 'Employees with this skill who are at least half free over the next 4 weeks.',
        avg_level DOUBLE COMMENT 'Average HR level of employees with this skill.',
        CONSTRAINT gold_skill_supply_pk PRIMARY KEY (skill)
    """
)
def gold_skill_supply():
    active = current_employees().where("status = 'active'").select("employee_id")
    # gold_weekly_capacity is defined in this pipeline, so Lakeflow refreshes it first.
    next_4_weeks = spark.read.table("gold_weekly_capacity")
    free = (
        next_4_weeks
        .where(col("week_start") < date_add(to_date(date_trunc("week", current_date())), 28))
        .groupBy("employee_id")
        .agg(avg("available_fte").alias("avg_available_fte_4w"))
    )
    taxonomy = silver("silver_skills_taxonomy").select("skill", col("category").alias("skill_category"))
    return (
        silver("silver_skills").join(active, "employee_id")
        .join(free, "employee_id", "left")
        .groupBy("skill")
        .agg(
            countDistinct("employee_id").alias("employees"),
            round_(avg("level"), 2).alias("avg_level"),
            countDistinct(when(col("level") >= 4, col("employee_id"))).alias("employees_level_4_plus"),
            round_(sum_("avg_available_fte_4w"), 2).alias("available_fte_next_4_weeks"),
            countDistinct(when(col("avg_available_fte_4w") >= 0.5, col("employee_id"))).alias("employees_half_free_next_4_weeks"),
        )
        .join(taxonomy, "skill", "right")
        .select(
            "skill", "skill_category",
            *[coalesce(col(c), lit(0)).alias(c) for c in
              ("employees", "employees_level_4_plus", "available_fte_next_4_weeks", "employees_half_free_next_4_weeks")],
            "avg_level",
        )
    )

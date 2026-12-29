# Data contracts

The exact shape of every source file. Phase 2 code is written against this file, and the evaluation in Phase 7 depends on the truth matching the other files. Change a contract here first, then the data, then the code.

Status: agreed 2026-12-23.

## The fictional company

- **Meridian Consulting**, a data and AI consultancy of about 300 people. Wave 1 covers about 100 of them; more join in later waves.
- **Practices:** Data Engineering, Analytics & BI, Data Science & AI, Cloud Platform.
- **Regions:** London, Manchester, Edinburgh, Dublin.
- **Grades** (lowest to highest): Analyst (1), Consultant (2), Senior Consultant (3), Manager (4), Senior Manager (5), Director (6).
- **Employment types:** permanent, contractor.
- **Wave 1 "as of" date:** 2026-12-21. Assignments and leave run up to 26 weeks from then; project requests start between January and April 2027.

## General rules

- All data is synthetic. Names are invented. Emails use `@meridian-consulting.example`. Phone numbers use the Ofcom drama range `+44 7700 900000` to `900999`, which are never assigned to real people.
- IDs: employees `E0001`, projects `P001`, requests `R001`, events `EV000001`.
- Dates are ISO `yyyy-mm-dd`. Timestamps are ISO 8601 UTC, for example `2026-12-21T09:30:00Z`.
- CSV: UTF-8, comma-separated, header row, double quotes where needed, no index column.
- JSON Lines: one JSON object per line, UTF-8, no wrapping array.
- Files are immutable. A change is a new file with a new name, never an overwrite.
- Lineage columns added by every bronze table, with the same names in every pipeline: `_source_file_path` (`_metadata.file_path`), `_ingested_at` (ingestion time), and `_source_file_name` (`_metadata.file_name`) where an entity reads values from the file name. Structured sources also keep `_rescued_data`. Quarantine tables add `_failed_rules` and `_quarantined_at`.
- Skills in structured files (skill events, truth, requirements) use the canonical name from the skills taxonomy (`landing.reference/skills_taxonomy.csv`). CVs and request text use free wording and synonyms, as people do.

## Landing files (read by the pipeline)

### `landing.cv_files`: CV documents

File name `<employee_id>_<yyyymmdd>.<pdf|docx>`, where the date is the CV's version date. A same-day second version gets a `_v2` suffix.

| Template | Share | Sections | Formats |
| --- | --- | --- | --- |
| `meridian_standard` | about 60% | Profile, Skills, Certifications, Experience, Education | PDF and DOCX |
| `northbridge_legacy` (acquired company) | about 25% | Summary, Technical Competencies, Career History, Qualifications | PDF |
| `contractor_agency` | about 15% | Agency header, Key Skills, Recent Assignments; less structure | DOCX |

Quality varies on purpose: `polished` (complete, concise), `sparse` (short, skills listed without years), `rambling` (long prose, skills buried in text). Every CV has a name, an email and a phone number, so masking has work to do. CV skill wording uses synonyms ("PySpark" for Apache Spark, "ADF" for Azure Data Factory). A CV may omit a real skill or claim one HR has not recorded. Both are deliberate and listed in the truth.

### `landing.hr_snapshots`: HR master data

File name `hr_snapshot_<yyyymmdd>.csv`. Each file is a full copy of the employee list on that date, including leavers until their end date. The snapshot date is in the file name and in a column.

| Column | Type | Notes |
| --- | --- | --- |
| `snapshot_date` | date | Same as the file name |
| `employee_id` | string | Key |
| `first_name`, `last_name` | string | Can change; the first renamed employee appears in wave 3 |
| `email` | string | Synthetic |
| `grade` | string | One of the six grades |
| `region` | string | One of the four regions |
| `practice` | string | One of the four practices |
| `manager_id` | string | Employee ID, empty for directors |
| `employment_type` | string | `permanent` or `contractor`. Contractors have a grade too, so matching works the same for everyone |
| `day_rate` | int | GBP per day, contractors only; empty for permanent staff |
| `status` | string | `active` or `leaver` |
| `start_date` | date | |
| `end_date` | date | Empty unless leaving |

Wave 1 has three snapshots (2026-12-15, 2026-12-18, 2026-12-21) with a few changes between them: two promotions, one region move, one leaver. That gives SCD2 history from the first run.

### `landing.skill_events`: skill changes from the HR skills system

File name `skill_events_<yyyymmdd>_<nnn>.jsonl`. Wave 1 starts with a baseline file (an upsert per employee and skill), followed by smaller change files.

| Field | Type | Notes |
| --- | --- | --- |
| `event_id` | string | Unique |
| `employee_id` | string | Key, with `skill` |
| `skill` | string | Canonical taxonomy name |
| `level` | int | 1 (awareness) to 5 (expert); null for deletes |
| `years` | int | Years of use; null for deletes |
| `op` | string | `upsert` or `delete` |
| `source` | string | `manager_review`, `self_assessment`, `certification` |
| `event_ts` | timestamp | Sequence column: the newest event wins, even if it arrives in an older file |

### `landing.assignments`: project assignments and leave

File name `assignments_<yyyymmdd>.csv`. A change log: every new or changed record is a new row, and the newest `updated_at` per `record_id` wins.

| Column | Type | Notes |
| --- | --- | --- |
| `record_id` | string | Key, for example `A00001` |
| `employee_id` | string | |
| `type` | string | `assignment` or `leave` |
| `project_id`, `project_name`, `client` | string | Empty for leave |
| `role` | string | Role on the project, empty for leave |
| `start_date`, `end_date` | date | |
| `fte` | decimal | 0.1 to 1.0 |
| `status` | string | `planned`, `confirmed` or `cancelled` |
| `updated_at` | timestamp | Sequence column |

### `landing.project_requests`: staffing requests

File name `request_<request_id>_<yyyymmdd>.txt`, where the date is the date received. Free text written like an email or brief from a project manager: client, what the project is, roles needed, dates, location, must-haves and nice-to-haves, sometimes vague or contradictory. The structured version of each request is in the truth (`project_requirements.jsonl`), never in the text file.

### `landing.project_summaries`: past project write-ups

File name `summary_<project_id>.md`. Half a page of free text per finished project: client, goal, approach, technologies, team members by name and role. Optional retrieval content.

### `landing.reference`: reference data from HR

`skills_taxonomy.csv` with columns `skill, category, synonyms`: about 60 canonical skills, synonyms separated by `|`, for example `Apache Spark,Data processing,PySpark|Spark`. HR owns it; the pipeline uses it to normalise CV wording, and evaluation uses it for synonym queries. A new version is a new file (`skills_taxonomy_<yyyymmdd>.csv`).

## Truth files (`truth.answer_key`, read only by evaluation)

### `employees_truth.jsonl`

One line per employee: what is really true, which the other files are written from.

```json
{"employee_id": "E0042", "first_name": "Priya", "last_name": "Nair",
 "grade": "Senior Consultant", "region": "Manchester", "practice": "Data Engineering",
 "employment_type": "permanent", "start_date": "2021-03-01",
 "skills": [{"skill": "Apache Spark", "level": 4, "years": 5}, {"skill": "Python", "level": 5, "years": 7}],
 "certifications": [{"name": "Databricks Certified Data Engineer Professional", "year": 2025}],
 "roles": [{"title": "Lead Data Engineer", "client": "Halden Retail", "start": "2024-01", "end": "2025-06"}],
 "cv": {"template": "meridian_standard", "quality": "polished", "format": "pdf"},
 "cv_omits": ["dbt"], "cv_claims_extra": [{"skill": "Kafka", "level": 3}],
 "hr_missing": ["Terraform"]}
```

`cv_omits`, `cv_claims_extra` and `hr_missing` are the deliberate gaps between truth, CV and HR. They feed `silver_skill_conflicts` checks and evaluation.

### `project_requirements.jsonl`

One line per request: the structured meaning of the free-text brief.

```json
{"request_id": "R007", "received_date": "2026-12-19", "client": "Halden Retail",
 "title": "Lakehouse migration", "region": "Manchester", "remote_ok": false,
 "start_date": "2027-02-01", "end_date": "2027-07-31",
 "roles": [{"role_title": "Senior Data Engineer", "headcount": 2,
            "grade_min": "Consultant", "grade_max": "Manager", "fte": 1.0,
            "must_have": [{"skill": "Apache Spark", "min_level": 4}, {"skill": "Databricks", "min_level": 3}],
            "nice_to_have": [{"skill": "dbt", "min_level": 2}]}],
 "case_type": "normal"}
```

`case_type` is `normal`, `no_valid_candidate` or `adversarial`. Ground truth (who should be shortlisted) is not stored: the evaluation job computes it from these requirements, the employee truth and availability on the evaluation date.

### `cv_manifest.jsonl`

One line per CV file: `file_name`, `employee_id`, `cv_date`, `template`, `quality`, `format` and `anomaly` (empty in wave 1; wave 3 uses `late_older_version`, `corrupted`, `scanned_image`, `duplicate`, `prompt_injection`, `renamed_employee`).

## Wave 1 size

| Files | Count |
| --- | --- |
| CVs | about 100 (one per employee) |
| HR snapshots | 3 |
| Skill event files | 1 baseline and 2 change files |
| Assignment files | 1 baseline and 1 change file |
| Project requests | 15 (12 normal, 2 with no valid candidate, 1 adversarial) |
| Project summaries | 10 |
| Reference | `skills_taxonomy_20261215.csv` |
| Truth | `employees_truth.jsonl`, `project_requirements.jsonl`, `cv_manifest.jsonl` |

-- Load the hidden answer key into tables in the `truth` schema.
--
-- Source: the truth files in the `truth.answer_key` volume (see docs/data-contracts.md).
-- Truth is a full snapshot, not a history: each wave replaces the three files in full
-- (fixed names), and this script replaces the tables. Re-run after every wave upload.
--
-- Not a pipeline on purpose: the ingestion pipeline must never read `truth`, Free Edition
-- allows one active pipeline per type, and a full reload of three small files needs nothing
-- incremental. Read only by the evaluation job (service principal staffmatch-eval).
--
-- Run in the SQL editor on a serverless warehouse: select the section for the catalog you
-- want and run it. Run the prod section only after the truth files are uploaded to prod.

-- ---------- staffmatch_dev ----------

CREATE OR REPLACE TABLE staffmatch_dev.truth.employees AS
SELECT
  employee_id, first_name, last_name, grade, region, practice, employment_type, day_rate,
  CAST(start_date AS DATE) AS start_date, status, CAST(end_date AS DATE) AS end_date,
  years_experience, skills, certifications, roles, cv, cv_omits, cv_claims_extra, hr_missing
FROM read_files('/Volumes/staffmatch_dev/truth/answer_key/employees_truth.jsonl', format => 'json');
COMMENT ON TABLE staffmatch_dev.truth.employees IS 'Hidden truth per employee: real skills, levels, years, roles, CV style and the deliberate gaps between truth, CV and HR. Evaluation only.';

CREATE OR REPLACE TABLE staffmatch_dev.truth.project_requirements AS
SELECT
  request_id, CAST(received_date AS DATE) AS received_date, client, title, region, remote_ok,
  CAST(start_date AS DATE) AS start_date, CAST(end_date AS DATE) AS end_date,
  roles, case_type, adversarial_note
FROM read_files('/Volumes/staffmatch_dev/truth/answer_key/project_requirements.jsonl', format => 'json');
COMMENT ON TABLE staffmatch_dev.truth.project_requirements IS 'Structured meaning of each free-text project request: roles, grades, FTE, must-haves and nice-to-haves, case type. Evaluation only.';

CREATE OR REPLACE TABLE staffmatch_dev.truth.cv_manifest AS
SELECT
  file_name, employee_id, CAST(cv_date AS DATE) AS cv_date, template, quality, format, anomaly
FROM read_files('/Volumes/staffmatch_dev/truth/answer_key/cv_manifest.jsonl', format => 'json');
COMMENT ON TABLE staffmatch_dev.truth.cv_manifest IS 'One row per CV file: owner, version date, template, quality, format and any deliberate anomaly. Evaluation only.';

-- ---------- staffmatch (prod) ----------

CREATE OR REPLACE TABLE staffmatch.truth.employees AS
SELECT
  employee_id, first_name, last_name, grade, region, practice, employment_type, day_rate,
  CAST(start_date AS DATE) AS start_date, status, CAST(end_date AS DATE) AS end_date,
  years_experience, skills, certifications, roles, cv, cv_omits, cv_claims_extra, hr_missing
FROM read_files('/Volumes/staffmatch/truth/answer_key/employees_truth.jsonl', format => 'json');
COMMENT ON TABLE staffmatch.truth.employees IS 'Hidden truth per employee: real skills, levels, years, roles, CV style and the deliberate gaps between truth, CV and HR. Evaluation only.';

CREATE OR REPLACE TABLE staffmatch.truth.project_requirements AS
SELECT
  request_id, CAST(received_date AS DATE) AS received_date, client, title, region, remote_ok,
  CAST(start_date AS DATE) AS start_date, CAST(end_date AS DATE) AS end_date,
  roles, case_type, adversarial_note
FROM read_files('/Volumes/staffmatch/truth/answer_key/project_requirements.jsonl', format => 'json');
COMMENT ON TABLE staffmatch.truth.project_requirements IS 'Structured meaning of each free-text project request: roles, grades, FTE, must-haves and nice-to-haves, case type. Evaluation only.';

CREATE OR REPLACE TABLE staffmatch.truth.cv_manifest AS
SELECT
  file_name, employee_id, CAST(cv_date AS DATE) AS cv_date, template, quality, format, anomaly
FROM read_files('/Volumes/staffmatch/truth/answer_key/cv_manifest.jsonl', format => 'json');
COMMENT ON TABLE staffmatch.truth.cv_manifest IS 'One row per CV file: owner, version date, template, quality, format and any deliberate anomaly. Evaluation only.';

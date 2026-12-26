-- One-time bootstrap: the platform layer the bundle does not own.
-- Run before the first `bundle deploy`. Safe to re-run: CREATE ... IF NOT EXISTS does
-- nothing for objects that exist, and the COMMENT ON statements keep comments in sync.
--
-- What it creates, per catalog:
--   catalog        staffmatch_dev (targets `personal` and `dev`), staffmatch (target `prod`)
--   landing        shared input volumes (cv_files, hr_snapshots, skill_events, assignments,
--                  project_requests, project_summaries, reference): files are uploaded once per catalog and read by
--                  every deployment that uses that catalog
--   truth          shared answer key: volume for the truth files; truth tables are loaded
--                  into this schema in Phase 1. Read only by evaluation.
-- The bundle (resources/uc.yml) owns only the per-target schemas bronze, silver, gold, ml.
--
-- Why here and not in the bundle:
--   - On Free Edition the Unity Catalog API that bundles use cannot create a catalog
--     ("Metastore storage root URL does not exist"). SQL uses Default Storage and works.
--   - Uploaded files must survive `bundle destroy`, and `personal` must not depend on
--     the shared `dev` deployment existing.
--   In a company this layer would be Terraform owned by the platform team.
--
-- Run in the SQL editor on a serverless warehouse (runs all statements).

-- ---------- staffmatch_dev: personal and shared dev ----------
CREATE CATALOG IF NOT EXISTS staffmatch_dev;
COMMENT ON CATALOG staffmatch_dev IS 'StaffMatch internal talent-matching platform. Personal and shared dev.';

CREATE SCHEMA IF NOT EXISTS staffmatch_dev.landing;
COMMENT ON SCHEMA staffmatch_dev.landing IS 'Shared landing zone. Uploaded source files, read by all dev deployments.';
CREATE VOLUME IF NOT EXISTS staffmatch_dev.landing.cv_files;
COMMENT ON VOLUME staffmatch_dev.landing.cv_files IS 'CV files (PDF, DOCX). Immutable, named <employee_id>_<yyyymmdd>.<ext>.';
CREATE VOLUME IF NOT EXISTS staffmatch_dev.landing.hr_snapshots;
COMMENT ON VOLUME staffmatch_dev.landing.hr_snapshots IS 'Daily HR master data snapshots (CSV).';
CREATE VOLUME IF NOT EXISTS staffmatch_dev.landing.skill_events;
COMMENT ON VOLUME staffmatch_dev.landing.skill_events IS 'Skill change events (JSON Lines) with upsert or delete flag.';
CREATE VOLUME IF NOT EXISTS staffmatch_dev.landing.assignments;
COMMENT ON VOLUME staffmatch_dev.landing.assignments IS 'Project assignments and leave (CSV).';
CREATE VOLUME IF NOT EXISTS staffmatch_dev.landing.project_requests;
COMMENT ON VOLUME staffmatch_dev.landing.project_requests IS 'Project staffing requests, one free-text file per request.';
CREATE VOLUME IF NOT EXISTS staffmatch_dev.landing.project_summaries;
COMMENT ON VOLUME staffmatch_dev.landing.project_summaries IS 'Past project summaries (text). Optional retrieval content.';
CREATE VOLUME IF NOT EXISTS staffmatch_dev.landing.reference;
COMMENT ON VOLUME staffmatch_dev.landing.reference IS 'Reference data from HR, e.g. the skills taxonomy (CSV).';

CREATE SCHEMA IF NOT EXISTS staffmatch_dev.truth;
COMMENT ON SCHEMA staffmatch_dev.truth IS 'Hidden answer key. Read only by the evaluation job.';
CREATE VOLUME IF NOT EXISTS staffmatch_dev.truth.answer_key;
COMMENT ON VOLUME staffmatch_dev.truth.answer_key IS 'Truth files (JSON Lines) before loading into truth tables. Evaluation only.';

-- ---------- staffmatch: production ----------
CREATE CATALOG IF NOT EXISTS staffmatch;
COMMENT ON CATALOG staffmatch IS 'StaffMatch internal talent-matching platform. Production.';

CREATE SCHEMA IF NOT EXISTS staffmatch.landing;
COMMENT ON SCHEMA staffmatch.landing IS 'Production landing zone. Uploaded source files.';
CREATE VOLUME IF NOT EXISTS staffmatch.landing.cv_files;
COMMENT ON VOLUME staffmatch.landing.cv_files IS 'CV files (PDF, DOCX). Immutable, named <employee_id>_<yyyymmdd>.<ext>.';
CREATE VOLUME IF NOT EXISTS staffmatch.landing.hr_snapshots;
COMMENT ON VOLUME staffmatch.landing.hr_snapshots IS 'Daily HR master data snapshots (CSV).';
CREATE VOLUME IF NOT EXISTS staffmatch.landing.skill_events;
COMMENT ON VOLUME staffmatch.landing.skill_events IS 'Skill change events (JSON Lines) with upsert or delete flag.';
CREATE VOLUME IF NOT EXISTS staffmatch.landing.assignments;
COMMENT ON VOLUME staffmatch.landing.assignments IS 'Project assignments and leave (CSV).';
CREATE VOLUME IF NOT EXISTS staffmatch.landing.project_requests;
COMMENT ON VOLUME staffmatch.landing.project_requests IS 'Project staffing requests, one free-text file per request.';
CREATE VOLUME IF NOT EXISTS staffmatch.landing.project_summaries;
COMMENT ON VOLUME staffmatch.landing.project_summaries IS 'Past project summaries (text). Optional retrieval content.';
CREATE VOLUME IF NOT EXISTS staffmatch.landing.reference;
COMMENT ON VOLUME staffmatch.landing.reference IS 'Reference data from HR, e.g. the skills taxonomy (CSV).';

CREATE SCHEMA IF NOT EXISTS staffmatch.truth;
COMMENT ON SCHEMA staffmatch.truth IS 'Hidden answer key. Read only by the evaluation job.';
CREATE VOLUME IF NOT EXISTS staffmatch.truth.answer_key;
COMMENT ON VOLUME staffmatch.truth.answer_key IS 'Truth files (JSON Lines) before loading into truth tables. Evaluation only.';

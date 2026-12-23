# Free Edition checks

What works and what does not on Databricks Free Edition for this project, with the evidence. Workspace on AWS, Databricks CLI v1.32.0.

| Date | Check | Result | Evidence and workaround |
| --- | --- | --- | --- |
| 2026-12-20 | Bundle deploy with OAuth (U2M) login | Works | `databricks bundle deploy -p DEFAULT` with `auth_type = databricks-cli`. No personal access token needed. |
| 2026-12-20 | `include` glob that matches no files | Works | `bundle validate --strict` passes with `resources/*.yml` and no `resources/` folder. |
| 2026-12-20 | Bundle creates a catalog (`resources.catalogs`) | Fails | `400 INVALID_STATE: Metastore storage root URL does not exist. Default Storage is enabled in your account. You can use the UI to create a new catalog using Default Storage, or please provide a storage location for the catalog.` Free Edition has no metastore storage root and does not allow custom storage locations. |
| 2026-12-20 | `CREATE CATALOG` in SQL (SQL editor, serverless warehouse) | Works | Uses Default Storage. Catalog first created by a SQL bootstrap (now `src/sql/bootstrap.sql`, which also creates the shared `landing` and `truth` schemas and volumes). |
| 2026-12-20 | Bundle creates schemas and managed volumes | Works | Six schemas and seven managed volumes from `resources/uc.yml`. Development mode prefixes schema names with `dev_<user>_`; catalog and volume names are not prefixed. |
| 2026-12-23 | `bundle destroy` after changing a target's mode | Works | State lives in the target's `root_path` (`state/` folder). The new production-mode `dev` used the same path as the old development-mode `dev`, so `destroy -t dev` found and deleted the old prefixed set. Renaming a target or changing `root_path` loses the state instead. |
| 2026-12-23 | Managed volume deletion | Delayed | Destroy output: files in dropped managed volumes are deleted from cloud storage within 30 days (`UNDROP` possible meanwhile). Relevant for the erasure runbook. |
| 2026-12-23 | `CREATE ... IF NOT EXISTS ... COMMENT` on re-run | Comment not updated | An existing object keeps its old comment. Use a separate `COMMENT ON` statement for each object so re-runs keep comments in sync. |
| 2026-12-23 | Each target's `files/` folder | Snapshot per deploy | A deploy uploads the local working copy (including uncommitted changes) to that target only. Run synced SQL from the most recently deployed target, or from the local repo. |
| 2026-12-23 | `git.branch` on a production-mode target | Works | `bundle plan`/`deploy -t dev` from `feature/ltl-ingestion` fails: "not on the right Git branch: expected develop". `--force` overrides. |

## Still to check (Phase 0 preflight)

See `docs/DESIGN.md`, Phase 0 and section 9: `ai_query` and chat endpoint name, embedding endpoint name, `ai_parse_document`, `ai_extract`, `ai_classify`, `ai_mask`, AI Search endpoint and Delta Sync index (also as bundle resources), file-arrival trigger on a volume, pipeline deploy.

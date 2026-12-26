# staffmatch

AI talent matching on Databricks: Lakeflow pipelines, AI Search, agents and MLflow evaluation, deployed with Declarative Automation Bundles.

StaffMatch is an internal talent-matching platform for a fictional consultancy. Given a project request, it finds the best-matched employees from their CVs, skills, availability and grade, and returns an explained shortlist for a person to approve. All data is synthetic. The full design and the phase-by-phase plan are in [`docs/DESIGN.md`](docs/DESIGN.md).

Status: Phase 0 (foundations) in progress.

## Getting started

This section gets you your own working copy (the `personal` target) in a Databricks workspace. It works on Databricks Free Edition.

### Prerequisites

- A Databricks workspace with Unity Catalog and a serverless SQL warehouse. Free Edition is enough.
- Permission to create catalogs in that workspace (only needed for the one-time bootstrap below).
- [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) v1.32 or later: `databricks --version`.
- Git.

### 1. Clone and log in

```
git clone https://github.com/lyubol/staffmatch.git
cd staffmatch
git checkout develop
databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile <profile>
databricks current-user me -p <profile>
```

`auth login` opens a browser for OAuth. No personal access token is needed. Use any profile name you like, and pass it with `-p <profile>` on every command below.

Start feature work from an up-to-date `develop`: `git checkout -b feature/<name>`.

### 2. Bootstrap the workspace (once per workspace)

Open [`src/sql/bootstrap.sql`](src/sql/bootstrap.sql) in the SQL editor, choose a serverless warehouse, and run all statements. If someone has already run it in your workspace, skip this step. It is safe to re-run.

It creates what the bundle does not own:

- catalogs `staffmatch_dev` (personal and shared dev) and `staffmatch` (prod)
- in each catalog, the shared `landing` schema with the upload volumes and the `truth` schema with the answer key

Why not in the bundle: on Free Edition a bundle cannot create a catalog, and uploaded files must survive `bundle destroy`. See [`docs/free-edition-checks.md`](docs/free-edition-checks.md).

### 3. Deploy your personal copy

```
databricks bundle validate --strict -p <profile>
databricks bundle deploy -t personal -p <profile>
```

`personal` is the default target and runs in development mode. You get your own schemas, prefixed with your user name, for example `staffmatch_dev.dev_<user>_silver`. Job and pipeline names get a `[dev <user>]` prefix and their schedules are paused. Nothing you do there affects other developers or the shared `dev` environment.

Use `databricks bundle plan -t personal -p <profile>` to preview what a deploy would change.

### 4. Upload data

Input files go into the shared landing volumes, once per catalog. Every deployment that uses the catalog reads them, so if the shared `dev` environment already has data, you do not need to upload anything.

| Volume | Files |
| --- | --- |
| `landing.cv_files` | CVs as PDF or DOCX, named `<employee_id>_<yyyymmdd>.<ext>`. Never overwrite a file: an updated CV is a new file |
| `landing.hr_snapshots` | Daily HR snapshot, CSV |
| `landing.skill_events` | Skill change events, JSON Lines |
| `landing.assignments` | Assignments and leave, CSV |
| `landing.project_requests` | One free-text file per request |
| `landing.project_summaries` | Past project summaries, text |
| `landing.reference` | Reference data from HR, for example `skills_taxonomy.csv` |
| `truth.answer_key` | Truth files for evaluation, JSON Lines. Restricted |

The synthetic data is not in this repo. Keep local copies under `data/` (gitignored) and upload with, for example:

```
databricks fs cp -r data/cv_files dbfs:/Volumes/staffmatch_dev/landing/cv_files -p <profile>
```

### 5. Clean up

```
databricks bundle destroy -t personal -p <profile>
```

This removes only your prefixed schemas and their tables. The catalogs and the shared `landing` and `truth` data stay.

## Environments and promotion

| Target | Git branch | Mode | Writes to | Deployed by |
| --- | --- | --- | --- | --- |
| `personal` | any `feature/*` | development | `staffmatch_dev.dev_<user>_*` | each developer |
| `dev` | `develop` | production | `staffmatch_dev.*` | CI from Phase 8; by hand until then |
| `prod` | `main` | production | `staffmatch.*` | CI from Phase 8; by hand until then |

Work flows through Git, not between workspaces:

1. Build on `feature/<name>` and deploy `-t personal` until it works.
2. Open a pull request into `develop` and merge it. Then `git checkout develop && git pull` and `databricks bundle deploy -t dev -p <profile>`.
3. When `dev` has run well, open a pull request from `develop` into `main`, merge it, then `git checkout main && git pull` and deploy `-t prod`.

The `dev` and `prod` targets are pinned to their branch with `git.branch`: the CLI refuses to deploy them from any other branch. Deploy only from a clean working tree, because a deploy uploads uncommitted changes too.

## Repository layout

```
databricks.yml      bundle root: variables and targets
resources/          bundle resources (schemas now; jobs, pipeline, AI Search, app later)
src/sql/            bootstrap.sql, later metric views and UC function tools
docs/               design, Free Edition findings, scoring, erasure runbook
```

The planned full layout is in [`CLAUDE.md`](CLAUDE.md).

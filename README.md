# Databricks ETL Challenge

Small ETL/ELT pipeline for hiring data (departments, jobs, hired employees) using a
Bronze → Silver → Gold Lakehouse architecture with PySpark, SparkSQL and Delta Lake,
designed to run as Databricks notebooks deployed via Databricks Asset Bundles.

See [`CHALLENGE.md`](CHALLENGE.md) for the original requirements.

## How to run

### Local

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Full pipeline: `./run_local.sh`. It runs the 5 notebooks in dependency order and saves
the outputs back into each `.ipynb`.

Tests: `./test.sh`. Lint: `ruff check .`

Notebooks can also be run one by one in an editor, in this order: `01_departments_pipeline`,
`01_jobs_pipeline` (either order between these two), `02_hired_employees_pipeline`,
`03_gold_aggregates`, `04_validation_reconciliation`. See the local dev note further down
about kernels.

### Databricks

```bash
DATABRICKS_HOST=https://<your-workspace>.azuredatabricks.net databricks bundle deploy -t dev
databricks bundle run etl_pipeline -t dev
```

## Project structure

```text
databricks_etl_challenge/
├── README.md
├── CHALLENGE.md
├── AI_USAGE.md
├── .gitignore
├── azure-pipelines.yml
├── databricks.yml                # Databricks Asset Bundle definition (job)
├── requirements.txt              # deps for local dev / CI (lint + tests)
├── pytest.ini                    # pythonpath = . so `from src...` resolves under pytest
├── run_local.sh                  # runs all notebooks locally, in dependency order
├── test.sh                       # runs pytest via the venv's explicit interpreter path
│
├── data/                         # challenge input (landing CSVs + API JSONs), versioned
│
├── src/
│   ├── shared/
│   │   ├── config.py              # catalog/schema/table names, paths
│   │   ├── spark_session.py       # get_spark(): works locally and in Databricks
│   │   └── common.py              # metadata cols, dedup tie-breaker, rejected_records I/O
│   └── domains/
│       ├── departments/
│       │   ├── bronze.py          # schema + ingest()
│       │   └── silver.py          # transform()
│       ├── jobs/
│       │   ├── bronze.py
│       │   └── silver.py
│       └── hired_employees/
│           ├── bronze.py          # schema + ingest_csv()/ingest_api()/ingest()
│           └── silver.py          # transform(), FK-checks against departments/jobs
│
├── notebooks/                    # numbered by DAG stage: 01s are independent, 02 needs
│   │                              # both 01s, 03/04 need everything before them
│   ├── 01_departments_pipeline.ipynb  # bronze → silver, self-contained
│   ├── 01_jobs_pipeline.ipynb         # bronze → silver, self-contained
│   ├── 02_hired_employees_pipeline.ipynb # bronze → silver; needs both 01s to have run
│   ├── 03_gold_aggregates.ipynb       # reads all three silver tables → gold outputs
│   └── 04_validation_reconciliation.ipynb # counts, reconciliation, dedup check, Delta audit
│
├── sql/
│   ├── gold_hires_by_department_job_quarter.sql
│   ├── gold_departments_above_average.sql
│   └── validation_reconciliation.sql
│
└── tests/                        # pure DataFrame-in/DataFrame-out tests for silver.transform();
    ├── conftest.py                # no Delta/Hive needed, so no metastore-lock headaches here
    ├── departments/test_silver.py
    ├── jobs/test_silver.py
    └── hired_employees/test_silver.py
```

## Design decisions

**Why split `src/` and `notebooks/`:** logic lives in plain, importable Python functions
so it can be unit-tested with `pytest` without a cluster; notebooks stay thin orchestration
layers that run as-is in Databricks.

**Why `src/domains/<domain>/` instead of `src/bronze.py` + `src/silver.py`:** each domain
(departments, jobs, hired_employees) is a self-contained bronze→silver pipeline, matching
how these are usually deployed in production: independent pipelines per domain, not one
process/module ingesting every entity together. `src/shared/` holds what's genuinely
cross-domain: config, the local/Databricks Spark session, and the handful of helpers
identical across all three domains (technical metadata columns, the dedup tie-breaker,
and `rejected_records` I/O).

**Why one notebook per domain (not per layer):** mirrors the `src/domains/` split.
`hired_employees` depends on `departments`/`jobs` already having a Silver table (FK
validation), so it must run after them. `silver.rejected_records` is shared across
domains, so each pipeline writes only its own slice via `write_rejected()`
(Delta `replaceWhere`), instead of overwriting the whole table.

**Local dev caveat:** each local notebook kernel is its own JVM with its own embedded
metastore; running two kernels at once causes metastore lock conflicts. This doesn't apply
in Databricks, where the catalog is a real always-on service shared across
notebooks/clusters. Locally, `./run_local.sh` avoids this entirely: it executes each
notebook as its own `nbconvert` process, in dependency order, one at a time, with outputs
saved back into the notebook (`--inplace`). Running notebooks interactively one by one also
works, just fully restart (not just idle) each kernel before starting the next one.

**Why `data/` is versioned but `output/`/`lakehouse/` are not:** `data/` is the challenge's
source input, needed for anyone to clone the repo and run the pipeline end to end. Generated
Bronze/Silver/Gold output is reproducible, so it's gitignored instead.

**Why `databricks.yml` has no cluster spec or workspace host:** tasks with no cluster
attached run on serverless compute, so there's no instance type or Spark version to keep in
sync with the local environment. The workspace host isn't set in the file either: it's
provided via `DATABRICKS_HOST` or a CLI profile at deploy time, so no workspace URL ends up
committed to the repo.

**CI/CD deploy step:** `azure-pipelines.yml`'s deploy step is a placeholder (an `echo`, not
a real `bundle deploy`), but it references `$(DATABRICKS_HOST)`, `$(DATABRICKS_CLIENT_ID)`
and `$(DATABRICKS_CLIENT_SECRET)` to show how it would authenticate for real: as secret
pipeline variables configured in Azure DevOps (Pipelines → Library), never committed to the
repo.

## Assumptions

- Duplicate `id`s are resolved by keeping the row from the latest source file (a date
  parsed out of the landing filename), falling back to `ingestion_timestamp` when no date
  can be parsed, such as the API pages. The challenge leaves this tie-breaker choice open;
  this is the one made here.
- "Rejected" and "discarded" are treated as the same thing. Every record that fails a rule
  or loses a duplicate tie-break lands in `silver.rejected_records` with a reason. There's
  no separate "discarded" bucket.
- For Gold metric 2 (departments above average hiring), the average is computed only over
  departments that hired at least one person in 2021. A department with zero hires has no
  "hired count" to include in that average.
- A non-integer id in the source CSV/JSON becomes `null` once Bronze reads it with an
  explicit `IntegerType` schema. So by the time a row reaches Silver, "id must be a valid
  integer" and "id must not be null" end up being the same check.

## Data quality rules

Common rules, all three domains: required fields not null, ids must be valid integers
(enforced at Bronze read, see Assumptions), duplicates resolved deterministically.

`hired_employees` also requires: `name` not null or empty, `datetime` a valid ISO
timestamp, `department_id` not null and present in `silver.departments`, `job_id` not null
and present in `silver.jobs`.

All of this is implemented in each domain's `src/domains/<domain>/silver.py`, in the
`transform()` function. A row can fail more than one rule at once; all of the reasons that
apply get written into `rejection_reason`, comma-separated.

## Load strategy and idempotency

Bronze and Silver tables are written with `overwrite` on every run, and Gold tables with
`CREATE OR REPLACE TABLE`. `silver.rejected_records` is shared across the three domain
pipelines, so instead of a plain overwrite (which would wipe out the other domains' rows),
each pipeline uses Delta's `replaceWhere` to overwrite only its own slice
(`write_rejected()` in `src/shared/common.py`).

This works because Bronze is fully reloaded from the landing files on every run, not
incrementally, and Silver/Gold are fully recomputed from Bronze with the same deterministic
rules each time. Re-running the pipeline on unchanged input can't create duplicates: it just
replaces each table with the same correct result.

`MERGE INTO` wasn't used. It fits a genuinely incremental pipeline better, where only
new or changed rows show up each run and the historical rows already in the target table
shouldn't be re-touched. Here, Bronze already reprocesses the whole landing folder every
run, so there's no "just the new rows" set to merge in the first place; `MERGE INTO` would
add match-key and update/insert/delete logic without changing the result. If this became a
real incremental pipeline (new files only, historical Bronze/Silver kept across runs
instead of reloaded), `MERGE INTO` would be the right call, since `overwrite` gets more
expensive as the historical data grows.

## How rejected records are handled

Every row that fails a Silver rule, or loses a duplicate-id tie-break, goes to
`silver.rejected_records` instead of being silently dropped. Columns: `table_name`,
`record_id`, `source_system`, `source_file`, `raw_payload` (the full original row as JSON),
`rejection_reason`, `rejection_timestamp`, `batch_id`. `to_rejected()` and
`write_rejected()` in `src/shared/common.py` build and write these rows; the actual rule
checks live in each domain's `silver.py`.

## How this runs in Azure Databricks

The notebooks are real Databricks notebooks (`.ipynb`). `databricks.yml` defines a
Databricks Asset Bundle job with one task per notebook, wired to the same dependency order
the local run follows. `databricks bundle deploy` uploads the whole repo, including
`data/`, into the workspace and creates the job; `databricks bundle run` runs it. Tasks
have no cluster spec, so they run on serverless compute.

`get_spark()` in `src/shared/spark_session.py` returns the already-active session
Databricks provides in that case, so the same notebook code runs unchanged locally and in
Databricks.

One open item: right now the notebooks read `data/` from the workspace-synced repo path.
This should work on a recent Databricks Runtime, but it hasn't been deploy-tested from
here, since this environment has no Databricks workspace access. The more production-shaped
approach, and the next step, is to upload `data/` to a Unity Catalog Volume and read from
there instead. See "What I would improve before production."

## What I would improve before production

- **Schema governance.** Schemas currently live as `StructType`s next to the ingestion code
  they serve, fine for one team owning all three domains, but with a dedicated data
  platform team, schema definitions should be owned/reviewed independently from pipeline
  code. Delta already enforces schema-on-write by default (Silver/Gold writes fail loudly
  on a mismatch, not silently), but that's an implicit default, not a documented policy.
  It's worth making explicit (e.g. Unity Catalog-managed contracts, enforced schema
  evolution rules per layer: permissive at Bronze, strict at Silver/Gold).
- **Unity Catalog Volumes.** Move `data/` off the workspace-synced repo path and into a
  Volume, and point the Bronze `ingest()` functions at it. Closer to how source data
  actually lands in a real Databricks setup, and removes the open question noted above.
- **Real CI/CD credentials.** Connect `azure-pipelines.yml` to an actual Azure DevOps
  project with the Databricks service principal variables configured, and confirm a full
  `databricks bundle deploy` run end to end instead of the current placeholder step.

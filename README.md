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

## Architecture

```mermaid
flowchart TB
    LD[landing/departments] --> BD[bronze.departments_raw]
    LJ[landing/jobs] --> BJ[bronze.jobs_raw]
    LH[landing/hired_employees + api] --> BH[bronze.hired_employees_raw]

    subgraph P1["01_departments_pipeline"]
        BD --> SD[silver.departments]
    end

    subgraph P2["01_jobs_pipeline"]
        BJ --> SJ[silver.jobs]
    end

    subgraph P3["02_hired_employees_pipeline"]
        BH --> SH[silver.hired_employees]
    end

    SD --> SH
    SJ --> SH

    SD --> RR[(silver.rejected_records)]
    SJ --> RR
    SH --> RR

    subgraph P4["03_gold_aggregates"]
        GA[gold.hires_by_department_job_quarter_2021]
        GB[gold.departments_above_average_hiring_2021]
    end

    SD --> P4
    SJ --> P4
    SH --> P4

    P4 --> P5["04_validation_reconciliation"]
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

**`src/` vs `notebooks/`:** logic lives in importable functions so it's unit-testable
without a cluster; notebooks stay thin orchestration layers.

**`src/domains/<domain>/` instead of `src/bronze.py` + `src/silver.py`:** each domain is a
self-contained bronze→silver pipeline, matching how these are usually separated in
production. `src/shared/` holds only what's genuinely cross-domain.

**One notebook per domain, not per layer:** mirrors the `src/domains/` split.
`hired_employees` runs after `departments`/`jobs` (FK validation). `rejected_records` is
shared, so each pipeline writes only its own slice via `write_rejected()`
(Delta `replaceWhere`).

**Local dev caveat:** local notebook kernels are separate JVMs with separate embedded
metastores; two running at once causes lock conflicts (not an issue in Databricks).
`./run_local.sh` avoids this by running one notebook process at a time.

**`data/` versioned, `output/`/`lakehouse/` not:** `data/` is the source input needed to
run the pipeline end to end; generated output is reproducible, so it's gitignored.

**`databricks.yml` has no cluster spec or workspace host:** no cluster attached means the
tasks run on serverless compute. The host comes from `DATABRICKS_HOST` or a CLI profile at
deploy time instead of being committed.

**CI/CD deploy step:** `azure-pipelines.yml`'s deploy step is a placeholder (`echo`, not a
real `bundle deploy`), but it references the secret pipeline variables
(`$(DATABRICKS_HOST)`, `$(DATABRICKS_CLIENT_ID)`, `$(DATABRICKS_CLIENT_SECRET)`) it would
need for real auth, configured in Azure DevOps and never committed.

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

## Status

- [x] Schemas + Bronze ingestion
- [x] Silver transformation, validation, rejected records
- [x] Idempotent load strategy
- [x] Gold aggregates
- [ ] Validation / reconciliation queries (built, not yet run/verified)
- [ ] Delta audit queries (built, not yet run/verified)
- [x] Unit tests
- [x] Databricks Asset Bundle job (`databricks.yml`); not deploy-tested (no workspace access from here)
- [x] CI/CD (`azure-pipelines.yml`); lint + tests verified locally, pipeline itself not run in Azure DevOps
- [x] `AI_USAGE.md`
- [x] README narrative sections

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

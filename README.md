# Databricks ETL Challenge

Small ETL/ELT pipeline for hiring data (departments, jobs, hired employees) using a
Bronze → Silver → Gold Lakehouse architecture with PySpark, SparkSQL and Delta Lake,
designed to run as Databricks notebooks deployed via Databricks Asset Bundles.

See [`CHALLENGE.md`](CHALLENGE.md) for the original requirements.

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
│           └── silver.py          # transform() — FK-checks against departments/jobs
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

**Why split `src/` and `notebooks/`:** logic lives in plain, importable Python functions
so it can be unit-tested with `pytest` without a cluster; notebooks stay thin orchestration
layers that run as-is in Databricks.

**Why `src/domains/<domain>/` instead of `src/bronze.py` + `src/silver.py`:** each domain
(departments, jobs, hired_employees) is a self-contained bronze→silver pipeline, matching
how these are usually deployed in production — independent pipelines per domain, not one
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
notebooks/clusters. Locally, run `./run_local.sh` — it executes each notebook as its own
`nbconvert` process, in dependency order, one at a time, with outputs saved back into the
notebook (`--inplace`). Running notebooks interactively one by one also works, just fully
restart (not just idle) each kernel before starting the next one.

**Why `data/` is versioned but `output/`/`lakehouse/` are not:** `data/` is the challenge's
source input, needed for anyone to clone the repo and run the pipeline end to end. Generated
Bronze/Silver/Gold output is reproducible, so it's gitignored instead.

This structure is being built incrementally, one piece at a time — not scaffolded up front.

## Status

- [x] Schemas + Bronze ingestion
- [x] Silver transformation, validation, rejected records
- [x] Idempotent load strategy
- [x] Gold aggregates
- [ ] Validation / reconciliation queries (built, not yet run/verified)
- [ ] Delta audit queries (built, not yet run/verified)
- [x] Unit tests
- [x] Databricks Asset Bundle job (`databricks.yml`) — not deploy-tested (no workspace access from here)
- [ ] CI/CD (`azure-pipelines.yml`)
- [ ] `AI_USAGE.md`
- [ ] README narrative sections the challenge asks for (how to run, design decisions,
      assumptions, data quality rules, load strategy, idempotency, rejected records
      handling, how this runs in Azure Databricks)

## What I would improve before production

- **Schema governance.** Schemas currently live as `StructType`s next to the ingestion code
  they serve — fine for one team owning all three domains, but with a dedicated data
  platform team, schema definitions should be owned/reviewed independently from pipeline
  code. Delta already enforces schema-on-write by default (Silver/Gold writes fail loudly
  on a mismatch, not silently), but that's an implicit default, not a documented policy —
  worth making explicit (e.g. Unity Catalog-managed contracts, enforced schema evolution
  rules per layer: permissive at Bronze, strict at Silver/Gold).

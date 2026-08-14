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
│
├── data/                         # challenge input (landing CSVs + API JSONs), versioned
│
├── src/
│   ├── config.py                 # catalog/schema/table names, paths
│   ├── schemas.py                # explicit StructTypes (departments, jobs, hired_employees)
│   ├── bronze.py                 # ingestion + technical metadata
│   └── silver.py                 # validation, dedup, rejection rules
│
├── notebooks/
│   ├── 01_bronze_ingest.ipynb       # thin wrapper calling src/bronze.py
│   ├── 02_silver_transform.ipynb    # thin wrapper calling src/silver.py
│   ├── 03_gold_aggregates.ipynb     # runs sql/ against silver tables
│   ├── 04_validation_reconciliation.ipynb
│   └── 05_delta_audit.ipynb         # DESCRIBE HISTORY, time travel
│
├── sql/
│   ├── gold_hires_by_department_job_quarter.sql
│   ├── gold_departments_above_average.sql
│   └── validation_reconciliation.sql
│
└── tests/
    ├── test_bronze.py
    └── test_silver.py
```

**Why split `src/` and `notebooks/`:** logic lives in plain, importable Python functions
so it can be unit-tested with `pytest` without a cluster; notebooks stay thin orchestration
layers that run as-is in Databricks.

**Why `data/` is versioned but `output/`/`lakehouse/` are not:** `data/` is the challenge's
source input, needed for anyone to clone the repo and run the pipeline end to end. Generated
Bronze/Silver/Gold output is reproducible, so it's gitignored instead.

This structure is being built incrementally, one piece at a time — not scaffolded up front.

## Status

- [ ] Schemas + Bronze ingestion
- [ ] Silver transformation, validation, rejected records
- [ ] Idempotent load strategy
- [ ] Gold aggregates
- [ ] Validation / reconciliation / Delta audit queries
- [ ] Databricks Asset Bundle job
- [ ] CI/CD (`azure-pipelines.yml`)
- [ ] `AI_USAGE.md`

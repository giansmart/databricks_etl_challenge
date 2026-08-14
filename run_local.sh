#!/bin/bash
# Runs the full pipeline locally, in dependency order, one notebook process at a time
# (avoids the embedded Derby metastore's single-writer lock — see README).
set -e

jupyter nbconvert --to notebook --execute --inplace notebooks/01_departments_pipeline.ipynb
jupyter nbconvert --to notebook --execute --inplace notebooks/01_jobs_pipeline.ipynb
jupyter nbconvert --to notebook --execute --inplace notebooks/02_hired_employees_pipeline.ipynb
jupyter nbconvert --to notebook --execute --inplace notebooks/03_gold_aggregates.ipynb
jupyter nbconvert --to notebook --execute --inplace notebooks/04_validation_reconciliation.ipynb

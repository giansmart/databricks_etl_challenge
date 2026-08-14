#!/bin/bash
set -e
export PYSPARK_PYTHON="$(pwd)/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$(pwd)/.venv/bin/python"

jupyter nbconvert --to notebook --execute --inplace notebooks/01_departments_pipeline.ipynb
jupyter nbconvert --to notebook --execute --inplace notebooks/01_jobs_pipeline.ipynb
jupyter nbconvert --to notebook --execute --inplace notebooks/02_hired_employees_pipeline.ipynb
jupyter nbconvert --to notebook --execute --inplace notebooks/03_gold_aggregates.ipynb
jupyter nbconvert --to notebook --execute --inplace notebooks/04_validation_reconciliation.ipynb

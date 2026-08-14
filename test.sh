#!/bin/bash
set -e
export PYSPARK_PYTHON="$(pwd)/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$(pwd)/.venv/bin/python"
.venv/bin/python -m pytest -v "$@"

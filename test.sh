#!/bin/bash
# Explicit venv interpreter path — immune to shell PATH/hash issues (e.g. running a
# global `pytest` before activating .venv in the same shell session).
set -e
.venv/bin/python -m pytest -v "$@"

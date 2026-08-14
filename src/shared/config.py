"""Central configuration: base paths, schema/table names (the lakehouse naming contract)."""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_ROOT = PROJECT_ROOT / "data"
SQL_ROOT = PROJECT_ROOT / "sql"

BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

BRONZE_DEPARTMENTS_TABLE = f"{BRONZE_SCHEMA}.departments_raw"
BRONZE_JOBS_TABLE = f"{BRONZE_SCHEMA}.jobs_raw"
BRONZE_HIRED_EMPLOYEES_TABLE = f"{BRONZE_SCHEMA}.hired_employees_raw"

SILVER_DEPARTMENTS_TABLE = f"{SILVER_SCHEMA}.departments"
SILVER_JOBS_TABLE = f"{SILVER_SCHEMA}.jobs"
SILVER_HIRED_EMPLOYEES_TABLE = f"{SILVER_SCHEMA}.hired_employees"
SILVER_REJECTED_RECORDS_TABLE = f"{SILVER_SCHEMA}.rejected_records"

GOLD_HIRES_BY_DEPARTMENT_JOB_QUARTER_TABLE = f"{GOLD_SCHEMA}.hires_by_department_job_quarter_2021"
GOLD_DEPARTMENTS_ABOVE_AVERAGE_TABLE = f"{GOLD_SCHEMA}.departments_above_average_hiring_2021"

# Used when a source does not carry its own source_system label (e.g. plain CSV landing files).
SOURCE_SYSTEM_CSV = "csv_landing"

"""Central configuration: base paths, schema/table names (the lakehouse naming contract)."""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_ROOT = PROJECT_ROOT / "data"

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

# Used when a source does not carry its own source_system label (e.g. plain CSV landing files).
SOURCE_SYSTEM_CSV = "csv_landing"

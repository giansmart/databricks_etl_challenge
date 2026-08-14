"""Central configuration: paths, schema/table names and source-system labels."""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_ROOT = PROJECT_ROOT / "data"

LANDING_DEPARTMENTS = DATA_ROOT / "landing" / "departments"
LANDING_JOBS = DATA_ROOT / "landing" / "jobs"
LANDING_HIRED_EMPLOYEES = DATA_ROOT / "landing" / "hired_employees"
API_HIRED_EMPLOYEES = DATA_ROOT / "api"

BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

BRONZE_DEPARTMENTS_TABLE = f"{BRONZE_SCHEMA}.departments_raw"
BRONZE_JOBS_TABLE = f"{BRONZE_SCHEMA}.jobs_raw"
BRONZE_HIRED_EMPLOYEES_TABLE = f"{BRONZE_SCHEMA}.hired_employees_raw"

# Used when a source does not carry its own source_system label (e.g. plain CSV landing files).
SOURCE_SYSTEM_CSV = "csv_landing"

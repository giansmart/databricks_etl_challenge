from datetime import datetime

from src.domains.hired_employees.silver import transform

INGESTION_TS = datetime(2024, 1, 1)
SCHEMA = (
    "id INT, name STRING, datetime STRING, department_id INT, job_id INT, "
    "source_system STRING, source_file STRING, ingestion_timestamp TIMESTAMP, batch_id STRING"
)


def _row(id_, name, dt, department_id, job_id, source_file="file:///data/landing/hired_employees/hired_employees_2021_01_01.csv"):
    return (id_, name, dt, department_id, job_id, "csv_landing", source_file, INGESTION_TS, "batch-1")


def _ref_ids(spark, *ids):
    return spark.createDataFrame([(i,) for i in ids], "id INT")


def test_valid_row_passes(spark):
    df = spark.createDataFrame([_row(1, "Ana", "2021-01-15T10:00:00Z", 1, 2)], SCHEMA)
    valid, rejected = transform(df, _ref_ids(spark, 1), _ref_ids(spark, 2))
    assert valid.count() == 1
    assert rejected.count() == 0


def test_null_name_is_rejected(spark):
    df = spark.createDataFrame([_row(1, None, "2021-01-15T10:00:00Z", 1, 2)], SCHEMA)
    valid, rejected = transform(df, _ref_ids(spark, 1), _ref_ids(spark, 2))
    assert valid.count() == 0
    assert "name is null/empty" in rejected.collect()[0]["rejection_reason"]


def test_invalid_datetime_is_rejected(spark):
    df = spark.createDataFrame([_row(1, "Ana", "not-a-date", 1, 2)], SCHEMA)
    valid, rejected = transform(df, _ref_ids(spark, 1), _ref_ids(spark, 2))
    assert valid.count() == 0
    assert "datetime is not a valid ISO timestamp" in rejected.collect()[0]["rejection_reason"]


def test_department_id_not_found_is_rejected(spark):
    df = spark.createDataFrame([_row(1, "Ana", "2021-01-15T10:00:00Z", 99, 2)], SCHEMA)
    valid, rejected = transform(df, _ref_ids(spark, 1), _ref_ids(spark, 2))
    assert valid.count() == 0
    assert "department_id not found in silver.departments" in rejected.collect()[0]["rejection_reason"]


def test_job_id_null_is_rejected(spark):
    df = spark.createDataFrame([_row(1, "Ana", "2021-01-15T10:00:00Z", 1, None)], SCHEMA)
    valid, rejected = transform(df, _ref_ids(spark, 1), _ref_ids(spark, 2))
    assert valid.count() == 0
    assert "job_id is null" in rejected.collect()[0]["rejection_reason"]


def test_duplicate_id_keeps_latest_by_source_file_date(spark):
    older = _row(1, "Old", "2021-01-15T10:00:00Z", 1, 2, source_file="file:///data/landing/hired_employees/hired_employees_2021_01_01.csv")
    newer = _row(1, "New", "2021-01-16T10:00:00Z", 1, 2, source_file="file:///data/landing/hired_employees/hired_employees_2021_01_02.csv")
    df = spark.createDataFrame([older, newer], SCHEMA)
    valid, rejected = transform(df, _ref_ids(spark, 1), _ref_ids(spark, 2))
    assert valid.count() == 1
    assert valid.collect()[0]["name"] == "New"
    assert rejected.count() == 1

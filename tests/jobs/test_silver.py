from datetime import datetime

from src.domains.jobs.silver import transform

INGESTION_TS = datetime(2024, 1, 1)
SCHEMA = "id INT, job STRING, source_system STRING, source_file STRING, ingestion_timestamp TIMESTAMP, batch_id STRING"


def _row(id_, job, source_file="file:///data/landing/jobs/jobs_2021_01_01.csv"):
    return (id_, job, "csv_landing", source_file, INGESTION_TS, "batch-1")


def test_valid_row_passes(spark):
    df = spark.createDataFrame([_row(1, "Recruiter")], SCHEMA)
    valid, rejected = transform(df)
    assert valid.count() == 1
    assert rejected.count() == 0


def test_null_id_is_rejected(spark):
    df = spark.createDataFrame([_row(None, "Recruiter")], SCHEMA)
    valid, rejected = transform(df)
    assert valid.count() == 0
    assert "id is null" in rejected.collect()[0]["rejection_reason"]


def test_empty_job_is_rejected(spark):
    df = spark.createDataFrame([_row(1, "  ")], SCHEMA)
    valid, rejected = transform(df)
    assert valid.count() == 0
    assert "job is null/empty" in rejected.collect()[0]["rejection_reason"]


def test_duplicate_id_keeps_latest_by_source_file_date(spark):
    older = _row(1, "Old Job", source_file="file:///data/landing/jobs/jobs_2021_01_01.csv")
    newer = _row(1, "New Job", source_file="file:///data/landing/jobs/jobs_2021_01_02.csv")
    df = spark.createDataFrame([older, newer], SCHEMA)
    valid, rejected = transform(df)
    assert valid.count() == 1
    assert valid.collect()[0]["job"] == "New Job"
    assert rejected.count() == 1
    assert "duplicate" in rejected.collect()[0]["rejection_reason"]

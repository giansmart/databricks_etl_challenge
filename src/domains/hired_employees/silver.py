from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from src.shared.common import to_rejected, validate_duplicates


def _validate_required_fields() -> list[Column]:
    return [
        F.when(F.col("id").isNull(), F.lit("id is null")),
        F.when(F.col("name").isNull() | (F.trim(F.col("name")) == ""), F.lit("name is null/empty")),
    ]


def _validate_datetime() -> list[Column]:
    return [F.when(F.to_timestamp("datetime").isNull(), F.lit("datetime is not a valid ISO timestamp"))]


def _validate_foreign_keys() -> list[Column]:
    return [
        F.when(F.col("department_id").isNull(), F.lit("department_id is null"))
         .when(F.col("_dept_id").isNull(), F.lit("department_id not found in silver.departments")),
        F.when(F.col("job_id").isNull(), F.lit("job_id is null"))
         .when(F.col("_job_id").isNull(), F.lit("job_id not found in silver.jobs")),
    ]


def transform(
    bronze_df: DataFrame, valid_departments: DataFrame, valid_jobs: DataFrame
) -> tuple[DataFrame, DataFrame]:
    dept_ids = valid_departments.select(F.col("id").alias("_dept_id"))
    job_ids = valid_jobs.select(F.col("id").alias("_job_id"))

    checked = bronze_df \
        .join(dept_ids, bronze_df.department_id == dept_ids._dept_id, "left") \
        .join(job_ids, bronze_df.job_id == job_ids._job_id, "left")

    reasons = F.concat_ws(
        ", ",
        *_validate_required_fields(),
        *_validate_datetime(),
        *_validate_foreign_keys(),
    )
    flagged = checked.withColumn("_reason", reasons).drop("_dept_id", "_job_id")
    invalid = flagged.filter(F.col("_reason") != "")
    valid_individual = flagged.filter(F.col("_reason") == "").drop("_reason")

    valid_ranked, duplicates = validate_duplicates(valid_individual)
    valid = valid_ranked.select(
        "id",
        "name",
        F.to_timestamp("datetime").alias("datetime"),
        "department_id",
        "job_id",
        "source_system",
        "batch_id",
        "ingestion_timestamp",
    )

    rejected = to_rejected(invalid, "silver.hired_employees") \
        .unionByName(to_rejected(duplicates, "silver.hired_employees"))
    return valid, rejected

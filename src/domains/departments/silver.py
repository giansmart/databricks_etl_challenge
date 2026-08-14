# id must be a valid integer: already enforced by Bronze's explicit IntegerType schema
# (non-numeric values are nulled out at read time), so "id is null" covers that rule too.
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from src.shared.common import to_rejected, validate_duplicates


def _validate_required_fields() -> list[Column]:
    return [
        F.when(F.col("id").isNull(), F.lit("id is null")),
        F.when(
            F.col("department").isNull() | (F.trim(F.col("department")) == ""),
            F.lit("department is null/empty"),
        ),
    ]


def transform(bronze_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    reasons = F.concat_ws(", ", *_validate_required_fields())
    flagged = bronze_df.withColumn("_reason", reasons)
    invalid = flagged.filter(F.col("_reason") != "")
    valid_individual = flagged.filter(F.col("_reason") == "").drop("_reason")

    valid_ranked, duplicates = validate_duplicates(valid_individual)
    valid = valid_ranked.select("id", "department", "source_system", "batch_id", "ingestion_timestamp")

    rejected = to_rejected(invalid, "silver.departments") \
        .unionByName(to_rejected(duplicates, "silver.departments"))
    return valid, rejected

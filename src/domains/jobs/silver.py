from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from src.shared.common import to_rejected, validate_duplicates


def _validate_required_fields() -> list[Column]:
    return [
        F.when(F.col("id").isNull(), F.lit("id is null")),
        F.when(F.col("job").isNull() | (F.trim(F.col("job")) == ""), F.lit("job is null/empty")),
    ]


def transform(bronze_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    reasons = F.concat_ws(", ", *_validate_required_fields())
    flagged = bronze_df.withColumn("_reason", reasons)
    invalid = flagged.filter(F.col("_reason") != "")
    valid_individual = flagged.filter(F.col("_reason") == "").drop("_reason")

    valid_ranked, duplicates = validate_duplicates(valid_individual)
    valid = valid_ranked.select("id", "job", "source_system", "batch_id", "ingestion_timestamp")

    rejected = to_rejected(invalid, "silver.jobs") \
        .unionByName(to_rejected(duplicates, "silver.jobs"))
    return valid, rejected

# id must be a valid integer: already enforced by Bronze's explicit IntegerType schema
# (non-numeric values are nulled out at read time), so "id is null" covers that rule too.
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.shared.common import rank_by_recency, to_rejected


def transform(bronze_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    reasons = F.concat_ws(
        ", ",
        F.when(F.col("id").isNull(), F.lit("id is null")),
        F.when(
            F.col("department").isNull() | (F.trim(F.col("department")) == ""),
            F.lit("department is null/empty"),
        ),
    )
    flagged = bronze_df.withColumn("_reason", reasons)
    invalid = flagged.filter(F.col("_reason") != "")
    valid_individual = flagged.filter(F.col("_reason") == "").drop("_reason")

    ranked = rank_by_recency(valid_individual)
    valid = ranked.filter(F.col("_rn") == 1).select(
        "id", "department", "source_system", "batch_id", "ingestion_timestamp"
    )
    duplicates = ranked.filter(F.col("_rn") > 1) \
        .withColumn("_reason", F.lit("duplicate id, superseded by a more recent record"))

    rejected = to_rejected(invalid, "silver.departments") \
        .unionByName(to_rejected(duplicates.drop("_rn", "_source_file_date"), "silver.departments"))
    return valid, rejected

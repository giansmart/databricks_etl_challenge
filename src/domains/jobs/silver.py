from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.shared.common import rank_by_recency, to_rejected


def transform(bronze_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    reasons = F.concat_ws(
        ", ",
        F.when(F.col("id").isNull(), F.lit("id is null")),
        F.when(F.col("job").isNull() | (F.trim(F.col("job")) == ""), F.lit("job is null/empty")),
    )
    flagged = bronze_df.withColumn("_reason", reasons)
    invalid = flagged.filter(F.col("_reason") != "")
    valid_individual = flagged.filter(F.col("_reason") == "").drop("_reason")

    ranked = rank_by_recency(valid_individual)
    valid = ranked.filter(F.col("_rn") == 1).select(
        "id", "job", "source_system", "batch_id", "ingestion_timestamp"
    )
    duplicates = ranked.filter(F.col("_rn") > 1) \
        .withColumn("_reason", F.lit("duplicate id, superseded by a more recent record"))

    rejected = to_rejected(invalid, "silver.jobs") \
        .unionByName(to_rejected(duplicates.drop("_rn", "_source_file_date"), "silver.jobs"))
    return valid, rejected

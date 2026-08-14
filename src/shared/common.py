# Shared across domain packages: batch ids, technical metadata, dedup tie-breaker,
# and rejected_records (a single table shared by all domains).
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.shared import config


def generate_batch_id() -> str:
    return str(uuid.uuid4())


def with_technical_metadata(df: DataFrame, source_system: str, batch_id: str) -> DataFrame:
    return df.withColumn("source_system", F.lit(source_system)) \
        .withColumn("source_file", F.input_file_name()) \
        .withColumn("ingestion_timestamp", F.current_timestamp()) \
        .withColumn("ingestion_date", F.current_date()) \
        .withColumn("batch_id", F.lit(batch_id))


def _rank_by_recency(df: DataFrame) -> DataFrame:
    # Tie-breaker for duplicate ids: prefer the row from the latest source file
    # (date parsed out of the landing filename, e.g. hired_employees_2021_01_02.csv),
    # falling back to ingestion_timestamp when no date can be parsed (e.g. API pages).
    dated = df.withColumn(
        "_source_file_date",
        F.to_date(F.regexp_extract("source_file", r"(\d{4}_\d{2}_\d{2})", 1), "yyyy_MM_dd"),
    )
    window = Window.partitionBy("id").orderBy(
        F.col("_source_file_date").desc_nulls_last(),
        F.col("ingestion_timestamp").desc(),
    )
    return dated.withColumn("_rn", F.row_number().over(window))


def validate_duplicates(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    ranked = _rank_by_recency(df)
    valid = ranked.filter(F.col("_rn") == 1).drop("_rn", "_source_file_date")
    duplicates = ranked.filter(F.col("_rn") > 1) \
        .withColumn("_reason", F.lit("duplicate id, superseded by a more recent record")) \
        .drop("_rn", "_source_file_date")
    return valid, duplicates


def to_rejected(df: DataFrame, table_name: str) -> DataFrame:
    payload_cols = [c for c in df.columns if c != "_reason"]
    return df.select(
        F.lit(table_name).alias("table_name"),
        F.col("id").cast("string").alias("record_id"),
        "source_system",
        "source_file",
        F.to_json(F.struct(*payload_cols)).alias("raw_payload"),
        F.col("_reason").alias("rejection_reason"),
        F.current_timestamp().alias("rejection_timestamp"),
        "batch_id",
    )


def write_rejected(spark: SparkSession, rejected_df: DataFrame, table_name: str) -> None:
    # rejected_records is shared across domain pipelines, so a plain overwrite would wipe
    # out other domains' rows. replaceWhere overwrites only this domain's own slice.
    full_table = config.SILVER_REJECTED_RECORDS_TABLE
    writer = rejected_df.write.format("delta").mode("overwrite")
    if spark.catalog.tableExists(full_table):
        writer = writer.option("replaceWhere", f"table_name = '{table_name}'")
    writer.saveAsTable(full_table)

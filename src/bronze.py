import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src import config
from src.schemas import (
    DEPARTMENTS_SCHEMA,
    HIRED_EMPLOYEES_API_SCHEMA,
    HIRED_EMPLOYEES_SCHEMA,
    JOBS_SCHEMA,
)


def generate_batch_id() -> str:
    return str(uuid.uuid4())


def _with_technical_metadata(df: DataFrame, source_system: str, batch_id: str) -> DataFrame:
    return df.withColumn("source_system", F.lit(source_system)) \
        .withColumn("source_file", F.input_file_name()) \
        .withColumn("ingestion_timestamp", F.current_timestamp()) \
        .withColumn("ingestion_date", F.current_date()) \
        .withColumn("batch_id", F.lit(batch_id))


def ingest_departments(spark: SparkSession, batch_id: str) -> DataFrame:
    df = spark.read.schema(DEPARTMENTS_SCHEMA) \
        .option("header", True) \
        .csv(str(config.LANDING_DEPARTMENTS))
    return _with_technical_metadata(df, config.SOURCE_SYSTEM_CSV, batch_id)


def ingest_jobs(spark: SparkSession, batch_id: str) -> DataFrame:
    df = spark.read.schema(JOBS_SCHEMA) \
        .option("header", True) \
        .csv(str(config.LANDING_JOBS))
    return _with_technical_metadata(df, config.SOURCE_SYSTEM_CSV, batch_id)


def ingest_hired_employees_csv(spark: SparkSession, batch_id: str) -> DataFrame:
    df = spark.read.schema(HIRED_EMPLOYEES_SCHEMA) \
        .option("header", True) \
        .csv(str(config.LANDING_HIRED_EMPLOYEES)) \
        .withColumn("api_page", F.lit(None).cast("int")) \
        .withColumn("api_has_next", F.lit(None).cast("boolean"))
    return _with_technical_metadata(df, config.SOURCE_SYSTEM_CSV, batch_id)


def ingest_hired_employees_api(spark: SparkSession, batch_id: str) -> DataFrame:
    # api_page/api_has_next kept for pagination completeness checks later on
    envelope = spark.read.schema(HIRED_EMPLOYEES_API_SCHEMA) \
        .option("multiLine", True) \
        .json(str(config.API_HIRED_EMPLOYEES)) \
        .withColumn("source_file", F.input_file_name())

    records = envelope.select(
        F.explode("data").alias("record"),
        "source_system",
        "source_file",
        F.col("page").alias("api_page"),
        F.col("has_next").alias("api_has_next"),
    ).select(
        "record.id",
        "record.name",
        "record.datetime",
        "record.department_id",
        "record.job_id",
        "api_page",
        "api_has_next",
        "source_system",
        "source_file",
    )

    return records.withColumn("ingestion_timestamp", F.current_timestamp()) \
        .withColumn("ingestion_date", F.current_date()) \
        .withColumn("batch_id", F.lit(batch_id))


def ingest_hired_employees(spark: SparkSession, batch_id: str) -> DataFrame:
    """Bronze union of both hired_employees sources: daily CSV batches + paginated API."""
    csv_df = ingest_hired_employees_csv(spark, batch_id)
    api_df = ingest_hired_employees_api(spark, batch_id)
    return csv_df.unionByName(api_df)

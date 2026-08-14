from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from src.shared import config
from src.shared.common import with_technical_metadata

# datetime stays StringType here on purpose — ISO validity is a Silver rule, not Bronze parsing.
SCHEMA = StructType(
    [
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("datetime", StringType(), True),
        StructField("department_id", IntegerType(), True),
        StructField("job_id", IntegerType(), True),
    ]
)

# The mock API wraps records in a pagination envelope: {page, has_next, source_system, data: [...]}.
API_SCHEMA = StructType(
    [
        StructField("page", IntegerType(), True),
        StructField("has_next", BooleanType(), True),
        StructField("source_system", StringType(), True),
        StructField("data", ArrayType(SCHEMA), True),
    ]
)

LANDING_PATH = config.DATA_ROOT / "landing" / "hired_employees"
API_PATH = config.DATA_ROOT / "api"


def ingest_csv(spark: SparkSession, batch_id: str) -> DataFrame:
    df = spark.read.schema(SCHEMA) \
        .option("header", True) \
        .csv(str(LANDING_PATH)) \
        .withColumn("api_page", F.lit(None).cast("int")) \
        .withColumn("api_has_next", F.lit(None).cast("boolean"))
    return with_technical_metadata(df, config.SOURCE_SYSTEM_CSV, batch_id)


def ingest_api(spark: SparkSession, batch_id: str) -> DataFrame:
    # api_page/api_has_next kept for pagination completeness checks later on
    envelope = spark.read.schema(API_SCHEMA) \
        .option("multiLine", True) \
        .json(str(API_PATH)) \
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


def ingest(spark: SparkSession, batch_id: str) -> DataFrame:
    return ingest_csv(spark, batch_id).unionByName(ingest_api(spark, batch_id))

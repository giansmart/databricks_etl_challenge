from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from src.shared import config
from src.shared.common import with_technical_metadata

SCHEMA = StructType(
    [
        StructField("id", IntegerType(), True),
        StructField("department", StringType(), True),
    ]
)

LANDING_PATH = config.DATA_ROOT / "landing" / "departments"


def ingest(spark: SparkSession, batch_id: str) -> DataFrame:
    df = spark.read.schema(SCHEMA).option("header", True).csv(str(LANDING_PATH))
    return with_technical_metadata(df, config.SOURCE_SYSTEM_CSV, batch_id)

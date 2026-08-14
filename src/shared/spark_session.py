# getOrCreate() returns Databricks' already-active session when one exists (these Delta
# configs are then no-ops there); it only builds a new local session when none exists yet.
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.shared import config


def get_spark(app_name: str) -> SparkSession:
    # warehouse/metastore are pinned to absolute paths under the repo root — otherwise
    # each local session resolves them relative to the kernel's cwd (which VS Code, a
    # plain script, and pytest all set differently), so notebook A's tables would be
    # invisible to notebook B's session even with enableHiveSupport().
    warehouse_dir = config.PROJECT_ROOT / "spark-warehouse"
    metastore_dir = config.PROJECT_ROOT / "metastore_db"
    builder = SparkSession.builder.appName(app_name) \
        .config("spark.sql.warehouse.dir", str(warehouse_dir)) \
        .config("javax.jdo.option.ConnectionURL", f"jdbc:derby:;databaseName={metastore_dir};create=true") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .enableHiveSupport()
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    # Hive/Derby WARN spam otherwise bloats notebook outputs (hit multi-MB files locally).
    spark.sparkContext.setLogLevel("ERROR")
    return spark

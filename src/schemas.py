# datetime stays StringType here on purpose — ISO validity is a Silver rule, not Bronze parsing.
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

DEPARTMENTS_SCHEMA = StructType(
    [
        StructField("id", IntegerType(), True),
        StructField("department", StringType(), True),
    ]
)

JOBS_SCHEMA = StructType(
    [
        StructField("id", IntegerType(), True),
        StructField("job", StringType(), True),
    ]
)

HIRED_EMPLOYEES_SCHEMA = StructType(
    [
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("datetime", StringType(), True),
        StructField("department_id", IntegerType(), True),
        StructField("job_id", IntegerType(), True),
    ]
)

# The mock API wraps records in a pagination envelope: {page, has_next, source_system, data: [...]}.
HIRED_EMPLOYEES_API_SCHEMA = StructType(
    [
        StructField("page", IntegerType(), True),
        StructField("has_next", BooleanType(), True),
        StructField("source_system", StringType(), True),
        StructField("data", ArrayType(HIRED_EMPLOYEES_SCHEMA), True),
    ]
)

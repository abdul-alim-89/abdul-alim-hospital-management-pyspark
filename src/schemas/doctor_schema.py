
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    StringType,
    IntegerType,
    DecimalType,
    BooleanType,
    TimestampType,
)

DOCTOR_SCHEMA = StructType([
    StructField("doctor_id", LongType(), False),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("specialization", StringType(), True),
    StructField("department_id", IntegerType(), True),
    StructField("experience", IntegerType(), True),
    StructField("fees", DecimalType(10, 2), True),
    StructField("is_active", BooleanType(), True),
    StructField("created_at", TimestampType(), True),
])

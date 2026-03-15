# ============================================================
# Section 2.4 — Orders Schema
# ============================================================


from pyspark.sql.types import (

    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
    DateType,

)

ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("order_timestamp", TimestampType(), False),
    StructField("status", StringType(), False),
    StructField("total_amount", DoubleType(), True),
    StructField("currency", StringType(), False),
    StructField("created_at", TimestampType(), False),

])

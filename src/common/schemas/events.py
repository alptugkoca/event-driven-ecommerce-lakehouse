# ============================================================
# Section 2.3 - Events Schema
# ============================================================

from pyspark.sql.types import (

    StructType,
    StructField,
    StringType,
    TimestampType,
    DateType,

)

EVENTS_SCHEMA = StructType ([

    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("user_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("event_timestamp", TimestampType(), False),
    StructField("event_date", DateType(), False),
    StructField("created_at", TimestampType(), True),   

])
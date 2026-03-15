from pyspark.sql.types import (

    StructType,
    StructField,
    StringType,
    TimestampType,
    BooleanType,

)

USERS_SCHEMA = StructType([

    StructField("user_id", StringType(), False),
    StructField('email', StringType(), True),
    StructField("country", StringType(), True),
    StructField("signup_timestamp", TimestampType(), True),
    StructField("is_active", BooleanType(), True),
    StructField("created_at", TimestampType(), True),

])

# ------------------------------------------------------------
# VALIDATION/SANITY CHECK
# ------------------------------------------------------------

"""
from src.common.schemas.products import PRODUCTS_SCHEMA
print(PRODUCTS_SCHEMA.simpleString())
"""

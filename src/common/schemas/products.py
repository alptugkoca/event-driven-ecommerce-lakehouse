# ============================================================
# Section 2.2 - Product Schemas 
# ============================================================

from pyspark.sql.types import (

    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
    BooleanType,

)

PRODUCTS_SCHEMA = StructType([

    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("currency", StringType(), True),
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


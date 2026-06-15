"""
schemas/bronze_schema.py
Spark DataFrame schemas cho Bronze, Silver, Gold layer.
"""

from pyspark.sql.types import (
    StructType, StructField,
    StringType, TimestampType, DateType,
    DoubleType, LongType, IntegerType, BooleanType,
    ArrayType, MapType,
)

# ─────────────────────────────────────────────
# BRONZE – Raw tick / OHLCV from Kafka
# ─────────────────────────────────────────────
BRONZE_OHLCV_SCHEMA = StructType([
    StructField("symbol",               StringType(),    nullable=False),
    StructField("event_time",           TimestampType(), nullable=False),
    StructField("ingest_time",          TimestampType(), nullable=False),
    StructField("open_time",            TimestampType(), nullable=False),
    StructField("close_time",           TimestampType(), nullable=True),
    StructField("interval",             StringType(),    nullable=True),
    StructField("open",                 DoubleType(),    nullable=True),
    StructField("high",                 DoubleType(),    nullable=True),
    StructField("low",                  DoubleType(),    nullable=True),
    StructField("close",                DoubleType(),    nullable=False),
    StructField("volume",               DoubleType(),    nullable=True),
    StructField("quote_volume",         DoubleType(),    nullable=True),
    StructField("trade_count",          IntegerType(),   nullable=True),
    StructField("taker_buy_base_vol",   DoubleType(),    nullable=True),
    StructField("taker_buy_quote_vol",  DoubleType(),    nullable=True),
    StructField("is_closed",            BooleanType(),   nullable=True),
    StructField("source",               StringType(),    nullable=True),
    StructField("partition_date",       DateType(),      nullable=True),
])


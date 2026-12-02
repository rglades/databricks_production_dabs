# Databricks notebook source
"""Lakeflow Stage 01 — Bronze Auto Loader ingestion for E-Commerce Orders CDC events."""

from __future__ import annotations

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType, TimestampType

CDC_EVENT_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_sku", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price_usd", DoubleType(), True),
        StructField("shipping_region", StringType(), True),
        StructField("op", StringType(), True),
        StructField("sequence_num", LongType(), True),
        StructField("event_timestamp", TimestampType(), True),
        StructField("_rescued_data", StringType(), True),
    ]
)


@dp.table(
    name="bronze_ecommerce_cdc_events",
    comment="Raw E-Commerce Orders CDC events ingested incrementally via Auto Loader from Unity Catalog Volume.",
)
@dp.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dp.expect_or_drop("valid_op", "op IN ('INSERT', 'UPDATE', 'DELETE')")
@dp.expect_or_drop("valid_sequence_num", "sequence_num IS NOT NULL AND sequence_num > 0")
@dp.expect_or_drop("valid_event_timestamp", "event_timestamp IS NOT NULL")
def bronze_ecommerce_cdc_events() -> DataFrame:
    """Stream raw CDC JSON files from UC Volume landing directory with explicit schema enforcement."""
    landing_volume_dir = spark.conf.get(
        "landing_volume_dir",
        "/Volumes/workspace/default/common/landing/ecommerce_cdc",
    )
    bundle_env = spark.conf.get("bundle_env", "dev")

    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.rescuedDataColumn", "_rescued_data")
        .schema(CDC_EVENT_SCHEMA)
        .load(landing_volume_dir)
        .withColumns(
            {
                "_ingested_at_utc": F.current_timestamp(),
                "_source_file": F.col("_metadata.file_path"),
                "_bundle_env": F.lit(bundle_env),
            }
        )
    )

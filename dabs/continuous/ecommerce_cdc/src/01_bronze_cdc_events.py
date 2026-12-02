# Databricks notebook source
"""Task 01 — Bronze Auto Loader stream: ingest E-Commerce Orders CDC JSON batches into Bronze Delta."""

from __future__ import annotations

import sys
from pathlib import Path

_COMMON_VOLUME_ROOT = "/Volumes/workspace/default/common"
if Path(_COMMON_VOLUME_ROOT, "dab_common").is_dir() and _COMMON_VOLUME_ROOT not in sys.path:
    sys.path.insert(0, _COMMON_VOLUME_ROOT)

from dab_common.orchestration import create_task_context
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


def transform_bronze_cdc_stream(raw_stream: DataFrame, bundle_env: str) -> DataFrame:
    """Filter invalid CDC records and append Bronze ingestion audit metadata."""
    return raw_stream.filter(
        F.col("order_id").isNotNull()
        & F.col("op").isin("INSERT", "UPDATE", "DELETE")
        & (F.col("sequence_num") > 0)
        & F.col("event_timestamp").isNotNull()
    ).withColumns(
        {
            "_ingested_at_utc": F.current_timestamp(),
            "_source_file": F.col("_metadata.file_path"),
            "_bundle_env": F.lit(bundle_env),
        }
    )


def main() -> None:
    dbutils.widgets.text("catalog", "workspace")
    dbutils.widgets.text("bronze_schema", "bronze_dev")
    dbutils.widgets.text("landing_volume_dir", "/Volumes/workspace/default/common/landing/ecommerce_cdc")
    dbutils.widgets.text("checkpoint_base_dir", "/Volumes/workspace/default/common/checkpoints/ecommerce_cdc")
    dbutils.widgets.text("bundle_env", "dev")

    catalog = dbutils.widgets.get("catalog")
    bronze_schema = dbutils.widgets.get("bronze_schema")
    landing_volume_dir = dbutils.widgets.get("landing_volume_dir")
    checkpoint_base_dir = dbutils.widgets.get("checkpoint_base_dir")
    bundle_env = dbutils.widgets.get("bundle_env")

    bronze_table = f"{catalog}.{bronze_schema}.ecommerce_cdc_events"
    schema_location = f"{checkpoint_base_dir}/{bundle_env}/bronze_schema"
    checkpoint_location = f"{checkpoint_base_dir}/{bundle_env}/bronze_stream"

    ctx = create_task_context(
        job_name="ecommerce_cdc_continuous_job",
        task_name="01_ingest_bronze_stream",
        environment=bundle_env,
        catalog=catalog,
    )
    ctx.logger.banner(
        title="Bronze Auto Loader CDC Ingestion",
        metadata={
            "Landing Volume": landing_volume_dir,
            "Target Bronze Table": bronze_table,
            "Checkpoint": checkpoint_location,
        },
    )

    with ctx.logger.step(f"Ensure Bronze schema {catalog}.{bronze_schema} exists"):
        ctx.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{bronze_schema}`")

    with ctx.logger.step(f"Stream CDC JSON batches into {bronze_table} (trigger availableNow=True)"):
        raw_stream = (
            ctx.spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.rescuedDataColumn", "_rescued_data")
            .option("cloudFiles.schemaLocation", schema_location)
            .schema(CDC_EVENT_SCHEMA)
            .load(landing_volume_dir)
        )
        bronze_df = transform_bronze_cdc_stream(raw_stream, bundle_env=bundle_env)
        # Use availableNow=True (not processingTime) so this task processes all uncheckpointed files and exits
        # cleanly, allowing Databricks to trigger downstream Silver/Gold tasks while the continuous job loops.
        query = (
            bronze_df.writeStream.format("delta")
            .outputMode("append")
            # Checkpoint tracks ingested file paths so re-runs only process newly landed Volume files.
            .option("checkpointLocation", checkpoint_location)
            .trigger(availableNow=True)
            .toTable(bronze_table)
        )
        query.awaitTermination()

    ctx.logger.info(f"Bronze Auto Loader micro-batch complete: {bronze_table}")


if __name__ == "__main__":
    main()

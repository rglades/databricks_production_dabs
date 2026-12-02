# Databricks notebook source
"""Task 02 — Silver SCD Type 2: Structured Streaming + foreachBatch + staged Delta MERGE INTO."""

from __future__ import annotations

import sys
from pathlib import Path

_COMMON_VOLUME_ROOT = "/Volumes/workspace/default/common"
if Path(_COMMON_VOLUME_ROOT, "dab_common").is_dir() and _COMMON_VOLUME_ROOT not in sys.path:
    sys.path.insert(0, _COMMON_VOLUME_ROOT)

from dab_common.orchestration import create_task_context
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def ensure_silver_scd2_table(spark: SparkSession, catalog: str, silver_schema: str, silver_table: str) -> None:
    """Create the Silver schema and SCD Type 2 Delta table (with Change Data Feed enabled) if needed."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{silver_schema}`")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {silver_table} (
            order_id STRING,
            customer_id STRING,
            product_sku STRING,
            order_status STRING,
            quantity INT,
            unit_price_usd DOUBLE,
            shipping_region STRING,
            sequence_num BIGINT,
            event_timestamp TIMESTAMP,
            effective_from TIMESTAMP,
            effective_to TIMESTAMP,
            is_current BOOLEAN,
            _silver_updated_at_utc TIMESTAMP
        )
        USING DELTA
        TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
        """
    )


def deduplicate_cdc_microbatch(batch_df: DataFrame) -> DataFrame:
    """Keep only the highest sequence_num event per order_id within a micro-batch."""
    window_spec = Window.partitionBy("order_id").orderBy(F.col("sequence_num").desc())
    return (
        batch_df.withColumn("_rn", F.row_number().over(window_spec))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def build_staged_scd2_updates(latest_df: DataFrame, active_silver_df: DataFrame) -> DataFrame:
    """Build the classic staged union for atomic SCD Type 2 Delta MERGE INTO.

    1. rows_to_close: existing active rows whose sequence_num is older than the incoming event
       (merge_key = order_id -> matches WHEN MATCHED to close is_current=false, effective_to=event_timestamp).
    2. rows_to_insert: non-DELETE incoming events that are either brand new or newer than the active row
       (merge_key = NULL -> triggers WHEN NOT MATCHED to insert a new active row).
    """
    joined_df = latest_df.alias("src").join(
        active_silver_df.select("order_id", "sequence_num").alias("tgt"),
        on="order_id",
        how="left",
    )

    # Guard against out-of-order late events: ignore incoming rows whose sequence_num is not newer than active state.
    newer_than_active = F.col("tgt.order_id").isNotNull() & (F.col("src.sequence_num") > F.col("tgt.sequence_num"))
    brand_new_or_newer = F.col("tgt.order_id").isNull() | (F.col("src.sequence_num") > F.col("tgt.sequence_num"))

    select_cols = [
        F.col("src.order_id").alias("order_id"),
        F.col("src.customer_id").alias("customer_id"),
        F.col("src.product_sku").alias("product_sku"),
        F.col("src.order_status").alias("order_status"),
        F.col("src.quantity").alias("quantity"),
        F.col("src.unit_price_usd").alias("unit_price_usd"),
        F.col("src.shipping_region").alias("shipping_region"),
        F.col("src.sequence_num").alias("sequence_num"),
        F.col("src.event_timestamp").alias("event_timestamp"),
    ]

    rows_to_close = joined_df.filter(newer_than_active).select(
        F.col("src.order_id").alias("merge_key"),
        *select_cols,
    )
    # NULL merge_key never matches tgt.order_id, forcing WHEN NOT MATCHED to insert the new active version
    # atomically in the same MERGE statement that closes the previous version.
    rows_to_insert = joined_df.filter((F.col("src.op") != "DELETE") & brand_new_or_newer).select(
        F.lit(None).cast("string").alias("merge_key"),
        *select_cols,
    )
    return rows_to_close.unionByName(rows_to_insert)


def merge_scd2_microbatch(batch_df: DataFrame, batch_id: int, silver_table: str) -> None:
    """Process one Structured Streaming micro-batch into Silver SCD Type 2 using Delta MERGE INTO."""
    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession
    latest_df = deduplicate_cdc_microbatch(batch_df)
    active_silver_df = spark.read.table(silver_table).filter(F.col("is_current"))
    staged_df = build_staged_scd2_updates(latest_df, active_silver_df)

    staged_view = f"_staged_ecommerce_cdc_batch_{batch_id}"
    staged_df.createOrReplaceTempView(staged_view)

    spark.sql(
        f"""
        MERGE INTO {silver_table} AS tgt
        USING {staged_view} AS src
        ON tgt.order_id = src.merge_key AND tgt.is_current = true
        WHEN MATCHED THEN
            UPDATE SET
                tgt.is_current = false,
                tgt.effective_to = src.event_timestamp,
                tgt._silver_updated_at_utc = current_timestamp()
        WHEN NOT MATCHED THEN
            INSERT (
                order_id, customer_id, product_sku, order_status, quantity,
                unit_price_usd, shipping_region, sequence_num, event_timestamp,
                effective_from, effective_to, is_current, _silver_updated_at_utc
            )
            VALUES (
                src.order_id, src.customer_id, src.product_sku, src.order_status, src.quantity,
                src.unit_price_usd, src.shipping_region, src.sequence_num, src.event_timestamp,
                src.event_timestamp, NULL, true, current_timestamp()
            )
        """
    )


def main() -> None:
    dbutils.widgets.text("catalog", "workspace")
    dbutils.widgets.text("bronze_schema", "bronze_dev")
    dbutils.widgets.text("silver_schema", "silver_dev")
    dbutils.widgets.text("checkpoint_base_dir", "/Volumes/workspace/default/common/checkpoints/ecommerce_cdc")
    dbutils.widgets.text("bundle_env", "dev")

    catalog = dbutils.widgets.get("catalog")
    bronze_schema = dbutils.widgets.get("bronze_schema")
    silver_schema = dbutils.widgets.get("silver_schema")
    checkpoint_base_dir = dbutils.widgets.get("checkpoint_base_dir")
    bundle_env = dbutils.widgets.get("bundle_env")

    bronze_table = f"{catalog}.{bronze_schema}.ecommerce_cdc_events"
    silver_table = f"{catalog}.{silver_schema}.ecommerce_orders_scd2"
    checkpoint_location = f"{checkpoint_base_dir}/{bundle_env}/silver_scd2_stream"

    ctx = create_task_context(
        job_name="ecommerce_cdc_continuous_job",
        task_name="02_merge_silver_scd2",
        environment=bundle_env,
        catalog=catalog,
    )
    ctx.logger.banner(
        title="Silver SCD Type 2 foreachBatch Delta MERGE",
        metadata={
            "Source Bronze Table": bronze_table,
            "Target Silver Table": silver_table,
            "Checkpoint": checkpoint_location,
        },
    )

    with ctx.logger.step(f"Ensure Silver SCD Type 2 table exists: {silver_table}"):
        ensure_silver_scd2_table(ctx.spark, catalog=catalog, silver_schema=silver_schema, silver_table=silver_table)

    with ctx.logger.step(f"Run foreachBatch SCD2 MERGE stream -> {silver_table}"):
        bronze_stream = ctx.spark.readStream.table(bronze_table)
        query = (
            bronze_stream.writeStream.foreachBatch(
                lambda df, bid: merge_scd2_microbatch(df, bid, silver_table=silver_table)
            )
            .option("checkpointLocation", checkpoint_location)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()

    ctx.logger.info(f"Silver SCD Type 2 foreachBatch MERGE finished: {silver_table}")


if __name__ == "__main__":
    main()

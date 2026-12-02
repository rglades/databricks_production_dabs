# Databricks notebook source
"""Task 03 — Gold Aggregations: Current-state orders, regional KPIs, and CDC version audit summary."""

from __future__ import annotations

import sys
from pathlib import Path

_COMMON_VOLUME_ROOT = "/Volumes/workspace/default/common"
if Path(_COMMON_VOLUME_ROOT, "dab_common").is_dir() and _COMMON_VOLUME_ROOT not in sys.path:
    sys.path.insert(0, _COMMON_VOLUME_ROOT)

from dab_common.orchestration import create_task_context, write_delta_table
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_current_state_orders(silver_df: DataFrame) -> DataFrame:
    """Filter Silver SCD Type 2 to active orders (is_current=true) and compute line_total_usd."""
    return silver_df.filter(F.col("is_current")).withColumns(
        {
            "line_total_usd": F.round(F.col("quantity") * F.col("unit_price_usd"), 2),
            "_gold_refreshed_at_utc": F.current_timestamp(),
        }
    )


def build_regional_kpis(current_orders_df: DataFrame) -> DataFrame:
    """Aggregate order counts, total units, gross revenue, and AOV by shipping_region and order_status."""
    return current_orders_df.groupBy("shipping_region", "order_status").agg(
        F.count("order_id").alias("order_count"),
        F.sum("quantity").alias("total_units"),
        F.round(F.sum("line_total_usd"), 2).alias("gross_revenue_usd"),
        F.round(F.avg("line_total_usd"), 2).alias("avg_order_value_usd"),
    )


def build_cdc_audit_summary(silver_df: DataFrame) -> DataFrame:
    """Summarize total SCD2 versions, sequence bounds, active status, and current status per order_id."""
    return silver_df.groupBy("order_id").agg(
        F.count("*").alias("total_versions"),
        F.min("sequence_num").alias("first_sequence_num"),
        F.max("sequence_num").alias("latest_sequence_num"),
        (F.max(F.when(F.col("is_current"), F.lit(1)).otherwise(F.lit(0))) == 1).alias("is_active"),
        F.max(F.when(F.col("is_current"), F.col("order_status"))).alias("current_status"),
    )


def main() -> None:
    dbutils.widgets.text("catalog", "workspace")
    dbutils.widgets.text("silver_schema", "silver_dev")
    dbutils.widgets.text("gold_schema", "gold_dev")
    dbutils.widgets.text("bundle_env", "dev")

    catalog = dbutils.widgets.get("catalog")
    silver_schema = dbutils.widgets.get("silver_schema")
    gold_schema = dbutils.widgets.get("gold_schema")
    bundle_env = dbutils.widgets.get("bundle_env")

    silver_table = f"{catalog}.{silver_schema}.ecommerce_orders_scd2"
    current_table = f"{catalog}.{gold_schema}.ecommerce_orders_current_state"
    kpis_table = f"{catalog}.{gold_schema}.ecommerce_order_kpis_by_region"
    audit_table = f"{catalog}.{gold_schema}.ecommerce_order_cdc_audit_summary"

    ctx = create_task_context(
        job_name="ecommerce_cdc_continuous_job",
        task_name="03_aggregate_gold_kpis",
        environment=bundle_env,
        catalog=catalog,
    )
    ctx.logger.banner(
        title="Gold Order KPIs & CDC Audit Summary",
        metadata={
            "Source Silver Table": silver_table,
            "Current State Table": current_table,
            "Regional KPIs Table": kpis_table,
            "CDC Audit Table": audit_table,
        },
    )

    with ctx.logger.step(f"Read Silver SCD Type 2 table {silver_table}"):
        silver_df = ctx.spark.read.table(silver_table)
        current_df = build_current_state_orders(silver_df)
        kpis_df = build_regional_kpis(current_df)
        audit_df = build_cdc_audit_summary(silver_df)

    write_delta_table(ctx, current_df, current_table, mode="overwrite", overwrite_schema=True)
    write_delta_table(ctx, kpis_df, kpis_table, mode="overwrite", overwrite_schema=True)
    write_delta_table(ctx, audit_df, audit_table, mode="overwrite", overwrite_schema=True)
    ctx.logger.info("Gold CDC aggregations finished.")


if __name__ == "__main__":
    main()

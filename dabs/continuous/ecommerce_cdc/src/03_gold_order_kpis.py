# Databricks notebook source
"""Lakeflow Stage 03 — Gold Materialized Views for current-state orders, regional KPIs, and CDC audit history."""

from __future__ import annotations

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_orders_current_state",
    comment="Active current-state E-Commerce orders filtered from Silver SCD Type 2 (__END_AT IS NULL).",
)
def gold_orders_current_state() -> DataFrame:
    """Return active non-deleted orders with computed line total."""
    return (
        spark.read.table("silver_ecommerce_orders_scd2")
        .filter(F.col("__END_AT").isNull())
        .withColumns(
            {
                "line_total_usd": F.round(F.col("quantity") * F.col("unit_price_usd"), 2),
                "_gold_refreshed_at_utc": F.current_timestamp(),
            }
        )
    )


@dp.materialized_view(
    name="gold_order_kpis_by_region",
    comment="Regional and order-status KPIs computed from active current-state orders.",
)
def gold_order_kpis_by_region() -> DataFrame:
    """Aggregate order counts, total units, gross revenue, and AOV by shipping_region and order_status."""
    return (
        spark.read.table("gold_orders_current_state")
        .groupBy("shipping_region", "order_status")
        .agg(
            F.count("order_id").alias("order_count"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("line_total_usd"), 2).alias("gross_revenue_usd"),
            F.round(F.avg("line_total_usd"), 2).alias("avg_order_value_usd"),
        )
    )


@dp.materialized_view(
    name="gold_order_cdc_audit_summary",
    comment="Per-order SCD Type 2 version history summary for verifying inserts, updates, deletes, and sequencing.",
)
def gold_order_cdc_audit_summary() -> DataFrame:
    """Summarize total SCD2 versions, sequence bounds, active status, and current order_status per order_id."""
    return (
        spark.read.table("silver_ecommerce_orders_scd2")
        .groupBy("order_id")
        .agg(
            F.count("*").alias("total_versions"),
            F.min("__START_AT").alias("first_sequence_num"),
            F.max("__START_AT").alias("latest_sequence_num"),
            (F.max(F.when(F.col("__END_AT").isNull(), F.lit(1)).otherwise(F.lit(0))) == 1).alias("is_active"),
            F.max(F.when(F.col("__END_AT").isNull(), F.col("order_status"))).alias("current_status"),
        )
    )

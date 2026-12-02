# Databricks notebook source
"""Lakeflow Stage 02 — Silver SCD Type 2 table maintained via Lakeflow AUTO CDC."""

from __future__ import annotations

from pyspark import pipelines as dp
from pyspark.sql import functions as F

dp.create_streaming_table(
    name="silver_ecommerce_orders_scd2",
    comment="SCD Type 2 E-Commerce Orders history maintained declaratively via Lakeflow AUTO CDC.",
    table_properties={
        "delta.enableChangeDataFeed": "true",
    },
)

dp.create_auto_cdc_flow(
    target="silver_ecommerce_orders_scd2",
    source="bronze_ecommerce_cdc_events",
    keys=["order_id"],
    sequence_by=F.col("sequence_num"),
    apply_as_deletes=F.expr("op = 'DELETE'"),
    except_column_list=["op", "sequence_num", "_rescued_data"],
    stored_as_scd_type=2,
)

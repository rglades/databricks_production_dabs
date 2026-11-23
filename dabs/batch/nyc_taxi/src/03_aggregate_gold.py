# Databricks notebook source
"""Task 03 — Gold Spark ETL: Aggregate Silver NYC Taxi trips into Gold pickup ZIP and route KPIs."""

from __future__ import annotations

import sys
from pathlib import Path

# Import shared `dab_common` directly from the Unity Catalog Volume (or local `common/` in unit tests)
_COMMON_VOLUME_ROOT = "/Volumes/workspace/default/common"
if Path(_COMMON_VOLUME_ROOT, "dab_common").is_dir() and _COMMON_VOLUME_ROOT not in sys.path:
    sys.path.insert(0, _COMMON_VOLUME_ROOT)

from dab_common.orchestration import create_task_context, write_delta_table
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def aggregate_silver_to_gold(silver_df: DataFrame) -> DataFrame:
    """Compute Gold trip volume, fare revenue, distance, and duration metrics by pickup_zip."""
    return (
        silver_df.groupBy("pickup_zip")
        .agg(
            F.count("*").alias("total_trips"),
            F.round(F.avg("trip_distance"), 2).alias("avg_trip_distance_miles"),
            F.round(F.avg("trip_duration_minutes"), 2).alias("avg_trip_duration_minutes"),
            F.round(F.avg("avg_speed_mph"), 2).alias("avg_speed_mph"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare_usd"),
            F.round(F.sum("fare_amount"), 2).alias("total_revenue_usd"),
            F.round(
                F.sum("fare_amount") / F.nullif(F.sum("trip_distance"), F.lit(0.0)),
                2,
            ).alias("revenue_per_mile_usd"),
        )
        .withColumn("_gold_updated_at_utc", F.current_timestamp())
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

    silver_table = f"{catalog}.{silver_schema}.nyc_taxi_trips"
    gold_table = f"{catalog}.{gold_schema}.nyc_taxi_zip_metrics"

    ctx = create_task_context(
        job_name="nyc_taxi_pipeline_job",
        task_name="03_aggregate_gold",
        environment=bundle_env,
        catalog=catalog,
    )
    ctx.logger.banner(
        title="Aggregate Silver Trips into Gold Route & ZIP KPIs",
        metadata={
            "Source Silver Table": silver_table,
            "Target Gold Table": gold_table,
        },
    )

    with ctx.logger.step(f"Read Silver table {silver_table} and compute Gold aggregations"):
        silver_df = ctx.spark.read.table(silver_table)
        gold_df = aggregate_silver_to_gold(silver_df)

    write_delta_table(ctx, gold_df, gold_table, mode="overwrite", overwrite_schema=True)
    ctx.logger.info(f"Gold aggregation finished: {gold_table}")


if __name__ == "__main__":
    main()

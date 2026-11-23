# Databricks notebook source
"""Task 01 — Bronze Spark ETL: Ingest public NYC Taxi trips (samples.nyctaxi.trips) into Bronze Delta."""

from __future__ import annotations

from pathlib import Path
import sys

# Import shared `dab_common` directly from the Unity Catalog Volume (or local `common/` in unit tests)
_COMMON_VOLUME_ROOT = "/Volumes/workspace/default/common"
if Path(_COMMON_VOLUME_ROOT, "dab_common").is_dir() and _COMMON_VOLUME_ROOT not in sys.path:
    sys.path.insert(0, _COMMON_VOLUME_ROOT)

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from dab_common.orchestration import (
    build_audit_metadata,
    create_task_context,
    validate_required_columns,
    write_delta_table,
)

REQUIRED_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "fare_amount",
    "pickup_zip",
    "dropoff_zip",
]


def build_bronze_dataframe(raw_df: DataFrame, bundle_env: str, source_table: str) -> DataFrame:
    """Validate raw schema and append standardized Bronze audit metadata columns."""
    validate_required_columns(raw_df.columns, REQUIRED_COLUMNS)

    env = bundle_env if bundle_env in {"dev", "staging", "prod"} else "dev"
    audit_meta = build_audit_metadata(
        environment=env,
        bundle_name="nyc_taxi_analytics",
        source_table=source_table,
    )

    return (
        raw_df.withColumn("_bundle_env", F.lit(audit_meta["_bundle_env"]))
        .withColumn("_bundle_name", F.lit(audit_meta["_bundle_name"]))
        .withColumn("_source_table", F.lit(audit_meta["_source_table"]))
        .withColumn("_ingested_at_utc", F.current_timestamp())
    )


def main() -> None:
    dbutils.widgets.text("catalog", "workspace")
    dbutils.widgets.text("bronze_schema", "bronze")
    dbutils.widgets.text("source_table", "samples.nyctaxi.trips")
    dbutils.widgets.text("bundle_env", "dev")

    catalog = dbutils.widgets.get("catalog")
    bronze_schema = dbutils.widgets.get("bronze_schema")
    source_table = dbutils.widgets.get("source_table")
    bundle_env = dbutils.widgets.get("bundle_env")

    target_bronze_table = f"{catalog}.{bronze_schema}.nyc_taxi_trips"

    ctx = create_task_context(
        job_name="nyc_taxi_pipeline_job",
        task_name="01_ingest_bronze",
        environment=bundle_env,
        catalog=catalog,
    )
    ctx.logger.banner(
        title="Ingest Public NYC Taxi Trips into Bronze",
        metadata={
            "Source Table": source_table,
            "Target Bronze Table": target_bronze_table,
        },
    )

    with ctx.logger.step(f"Read source table {source_table} and validate schema"):
        raw_df = ctx.spark.read.table(source_table)
        bronze_df = build_bronze_dataframe(raw_df, bundle_env, source_table)

    write_delta_table(ctx, bronze_df, target_bronze_table, mode="overwrite")
    ctx.logger.info(f"Bronze ingestion finished: {target_bronze_table}")


if __name__ == "__main__":
    main()

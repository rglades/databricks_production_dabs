"""Task 01 — Bronze Spark ETL: Ingest public NYC Taxi trips (samples.nyctaxi.trips) into Bronze Delta."""

from __future__ import annotations

import argparse
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.orchestration import build_audit_metadata, create_task_context, write_delta_table
from common.testing import validate_required_columns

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


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="01_ingest_bronze: Ingest raw NYC taxi trips into Bronze.")
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--bronze-schema", default="bronze")
    parser.add_argument("--source-table", default="samples.nyctaxi.trips")
    parser.add_argument("--bundle-env", default="dev")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    target_bronze_table = f"{args.catalog}.{args.bronze_schema}.nyc_taxi_trips"

    ctx = create_task_context(
        job_name="nyc_taxi_pipeline_job",
        task_name="01_ingest_bronze",
        environment=args.bundle_env,
        catalog=args.catalog,
    )
    ctx.logger.banner(
        title="Ingest Public NYC Taxi Trips into Bronze",
        metadata={
            "Source Table": args.source_table,
            "Target Bronze Table": target_bronze_table,
        },
    )

    with ctx.logger.step(f"Read source table {args.source_table} and validate schema"):
        raw_df = ctx.spark.read.table(args.source_table)
        bronze_df = build_bronze_dataframe(raw_df, args.bundle_env, args.source_table)

    write_delta_table(ctx, bronze_df, target_bronze_table, mode="overwrite")
    ctx.logger.info(f"Bronze ingestion finished: {target_bronze_table}")


if __name__ == "__main__":
    main()

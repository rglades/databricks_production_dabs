"""Task 02 — Silver Spark ETL: Clean, deduplicate, and enrich Bronze NYC Taxi trips into Silver Delta."""

from __future__ import annotations

import argparse
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.orchestration import create_task_context, write_delta_table


def transform_bronze_to_silver(bronze_df: DataFrame) -> DataFrame:
    """Filter invalid trips, deduplicate records, and derive trip duration and speed features."""
    duration_minutes = (
        F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")
    ) / F.lit(60.0)

    return (
        bronze_df.filter(
            (F.col("trip_distance") > 0)
            & (F.col("fare_amount") > 0)
            & F.col("pickup_zip").isNotNull()
            & F.col("dropoff_zip").isNotNull()
            & (F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime"))
        )
        .dropDuplicates(
            [
                "tpep_pickup_datetime",
                "tpep_dropoff_datetime",
                "pickup_zip",
                "dropoff_zip",
                "trip_distance",
                "fare_amount",
            ]
        )
        .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        .withColumn("trip_duration_minutes", F.round(duration_minutes, 2))
        .withColumn(
            "avg_speed_mph",
            F.round(
                F.col("trip_distance") / F.nullif(duration_minutes / F.lit(60.0), F.lit(0.0)),
                2,
            ),
        )
        .filter((F.col("trip_duration_minutes") > 0) & (F.col("avg_speed_mph") <= 100.0))
        .withColumn("_silver_processed_at_utc", F.current_timestamp())
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="02_transform_silver: Transform Bronze trips into Silver.")
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--bronze-schema", default="bronze")
    parser.add_argument("--silver-schema", default="silver")
    parser.add_argument("--bundle-env", default="dev")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    bronze_table = f"{args.catalog}.{args.bronze_schema}.nyc_taxi_trips"
    silver_table = f"{args.catalog}.{args.silver_schema}.nyc_taxi_trips"

    ctx = create_task_context(
        job_name="nyc_taxi_pipeline_job",
        task_name="02_transform_silver",
        environment=args.bundle_env,
        catalog=args.catalog,
    )
    ctx.logger.banner(
        title="Clean & Enrich Bronze Trips into Silver",
        metadata={
            "Source Bronze Table": bronze_table,
            "Target Silver Table": silver_table,
        },
    )

    with ctx.logger.step(f"Read Bronze table {bronze_table} and apply Silver transformations"):
        bronze_df = ctx.spark.read.table(bronze_table)
        silver_df = transform_bronze_to_silver(bronze_df)

    write_delta_table(ctx, silver_df, silver_table, mode="overwrite")
    ctx.logger.info(f"Silver transformation finished: {silver_table}")


if __name__ == "__main__":
    main()

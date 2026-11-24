# Databricks notebook source
"""Task 01 — Bronze Spark ETL: Download external NYC TLC Yellow Taxi Parquet via HTTPS into Bronze Delta."""

from __future__ import annotations

import sys
from pathlib import Path
from urllib.parse import urlparse

# Import shared `dab_common` directly from the Unity Catalog Volume (or local `common/` in unit tests)
_COMMON_VOLUME_ROOT = "/Volumes/workspace/default/common"
if Path(_COMMON_VOLUME_ROOT, "dab_common").is_dir() and _COMMON_VOLUME_ROOT not in sys.path:
    sys.path.insert(0, _COMMON_VOLUME_ROOT)

import httpx
from dab_common.orchestration import (
    build_audit_metadata,
    create_task_context,
    validate_required_columns,
    write_delta_table,
)
from pydantic import BaseModel, Field
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

DEFAULT_SOURCE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
DEFAULT_LANDING_DIR = "/Volumes/workspace/default/common/landing/nyc_taxi"

REQUIRED_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "trip_distance",
    "fare_amount",
    "pickup_zip",
    "dropoff_zip",
]


class BronzeTaskConfig(BaseModel):
    """Validated runtime parameters for the 01_ingest_bronze task."""

    catalog: str = Field(min_length=1)
    bronze_schema: str = Field(min_length=1)
    source_url: str = Field(min_length=1, pattern="^https?://")
    landing_volume_dir: str = Field(min_length=1)
    bundle_env: str = Field(default="dev", pattern="^(dev|staging|prod)$")


def download_external_dataset(source_url: str, landing_volume_dir: str) -> str:
    """Stream an external dataset over HTTPS into a Unity Catalog Volume landing directory."""
    landing_dir = Path(landing_volume_dir)
    landing_dir.mkdir(parents=True, exist_ok=True)

    filename = Path(urlparse(source_url).path).name or "dataset.parquet"
    dest_path = landing_dir / filename

    with httpx.stream("GET", source_url, follow_redirects=True, timeout=120.0) as resp:
        resp.raise_for_status()
        with dest_path.open("wb") as out_file:
            for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                out_file.write(chunk)

    if dest_path.stat().st_size == 0:
        raise ValueError(f"Downloaded file at {dest_path} is empty (0 bytes).")
    return str(dest_path)


def normalize_raw_columns(df: DataFrame) -> DataFrame:
    """Map external NYC TLC Parquet columns (PULocationID/DOLocationID) to the Bronze schema contract."""
    if "PULocationID" in df.columns and "pickup_zip" not in df.columns:
        df = df.select(
            F.col("tpep_pickup_datetime").cast("timestamp").alias("tpep_pickup_datetime"),
            F.col("tpep_dropoff_datetime").cast("timestamp").alias("tpep_dropoff_datetime"),
            F.col("trip_distance").cast("double").alias("trip_distance"),
            F.col("fare_amount").cast("double").alias("fare_amount"),
            F.col("PULocationID").cast("int").alias("pickup_zip"),
            F.col("DOLocationID").cast("int").alias("dropoff_zip"),
        )
    validate_required_columns(df.columns, REQUIRED_COLUMNS)
    return df


def build_bronze_dataframe(raw_df: DataFrame, bundle_env: str, source_url: str) -> DataFrame:
    """Normalize schema, validate required columns, and append Bronze audit metadata in one projection."""
    normalized_df = normalize_raw_columns(raw_df)

    env = bundle_env if bundle_env in {"dev", "staging", "prod"} else "dev"
    audit_meta = build_audit_metadata(
        environment=env,
        bundle_name="nyc_taxi",
        source_table=source_url,
    )

    return normalized_df.withColumns(
        {
            "_bundle_env": F.lit(audit_meta["_bundle_env"]),
            "_bundle_name": F.lit(audit_meta["_bundle_name"]),
            "_source_table": F.lit(audit_meta["_source_table"]),
            "_ingested_at_utc": F.current_timestamp(),
        }
    )


def main() -> None:
    dbutils.widgets.text("catalog", "workspace")
    dbutils.widgets.text("bronze_schema", "bronze_dev")
    dbutils.widgets.text("source_url", DEFAULT_SOURCE_URL)
    dbutils.widgets.text("landing_volume_dir", DEFAULT_LANDING_DIR)
    dbutils.widgets.text("bundle_env", "dev")

    cfg = BronzeTaskConfig(
        catalog=dbutils.widgets.get("catalog"),
        bronze_schema=dbutils.widgets.get("bronze_schema"),
        source_url=dbutils.widgets.get("source_url"),
        landing_volume_dir=dbutils.widgets.get("landing_volume_dir"),
        bundle_env=dbutils.widgets.get("bundle_env"),
    )

    target_bronze_table = f"{cfg.catalog}.{cfg.bronze_schema}.nyc_taxi_trips"

    ctx = create_task_context(
        job_name="nyc_taxi_pipeline_job",
        task_name="01_ingest_bronze",
        environment=cfg.bundle_env,
        catalog=cfg.catalog,
    )
    ctx.logger.banner(
        title="Ingest External NYC TLC Trips into Bronze",
        metadata={
            "Source URL": cfg.source_url,
            "Landing Volume Dir": cfg.landing_volume_dir,
            "Target Bronze Table": target_bronze_table,
        },
    )

    with ctx.logger.step(f"Download external Parquet from {cfg.source_url}"):
        local_parquet_path = download_external_dataset(cfg.source_url, cfg.landing_volume_dir)
        ctx.logger.info(f"Landed external dataset at: {local_parquet_path}")

    with ctx.logger.step(f"Read landed Parquet {local_parquet_path} and normalize schema"):
        raw_df = ctx.spark.read.parquet(local_parquet_path).limit(100000)
        bronze_df = build_bronze_dataframe(raw_df, cfg.bundle_env, cfg.source_url)

    write_delta_table(ctx, bronze_df, target_bronze_table, mode="overwrite", overwrite_schema=True)
    ctx.logger.info(f"Bronze ingestion finished: {target_bronze_table}")


if __name__ == "__main__":
    main()

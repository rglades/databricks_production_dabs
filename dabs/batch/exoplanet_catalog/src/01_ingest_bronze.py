# Databricks notebook source
"""Task 01 — Bronze Spark ETL: Download NASA Exoplanet Archive data via HTTPS into Bronze Delta."""

from __future__ import annotations

import sys
from pathlib import Path
from urllib.parse import parse_qs, urlparse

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

DEFAULT_SOURCE_URL = (
    "https://exoplanetarchive.ipac.caltech.edu/TAP/sync?"
    "query=select+pl_name,hostname,discoverymethod,disc_year,disc_facility,"
    "pl_orbper,pl_rade,pl_bmasse,pl_eqt,pl_orbsmax,pl_orbeccen,"
    "st_teff,st_rad,st_mass,sy_dist,sy_vmag+from+pscomppars&format=csv"
)
DEFAULT_LANDING_DIR = "/Volumes/workspace/default/common/landing/exoplanet_catalog"

REQUIRED_COLUMNS = [
    "pl_name",
    "hostname",
    "discoverymethod",
    "disc_year",
    "disc_facility",
    "pl_orbper",
    "pl_rade",
    "pl_bmasse",
    "pl_eqt",
    "pl_orbsmax",
    "pl_orbeccen",
    "st_teff",
    "st_rad",
    "st_mass",
    "sy_dist",
    "sy_vmag",
]


class BronzeTaskConfig(BaseModel):
    """Validated runtime parameters for the 01_ingest_bronze task."""

    catalog: str = Field(min_length=1)
    bronze_schema: str = Field(min_length=1)
    source_url: str = Field(
        min_length=1, pattern=r"^https?://", description="NASA Exoplanet Archive source URL"
    )
    landing_volume_dir: str = Field(min_length=1)
    bundle_env: str = Field(default="dev", pattern="^(dev|staging|prod)$")


def _resolve_landing_filename(source_url: str) -> str:
    """Determine a clean local filename from a URL path or query parameters."""
    parsed = urlparse(source_url)
    query_params = parse_qs(parsed.query)
    fmt = (query_params.get("format", [""])[0] or "").lower()
    if fmt == "csv" or parsed.path.lower().endswith(".csv"):
        return "nasa_exoplanets.csv"
    if parsed.path.lower().endswith(".parquet"):
        return "nasa_exoplanets.parquet"
    return Path(parsed.path).name or "nasa_exoplanets.csv"


def download_external_dataset(source_url: str, landing_volume_dir: str) -> str:
    """Stream an external dataset over HTTPS into a Unity Catalog Volume landing directory."""
    landing_dir = Path(landing_volume_dir)
    landing_dir.mkdir(parents=True, exist_ok=True)

    dest_path = landing_dir / _resolve_landing_filename(source_url)

    with httpx.stream("GET", source_url, follow_redirects=True, timeout=120.0) as resp:
        resp.raise_for_status()
        with dest_path.open("wb") as out_file:
            for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                out_file.write(chunk)

    if dest_path.stat().st_size == 0:
        raise ValueError(f"Downloaded file at {dest_path} is empty (0 bytes).")
    return str(dest_path)


def normalize_raw_columns(df: DataFrame) -> DataFrame:
    """Cast raw exoplanet columns to proper types and validate schema contract."""
    validate_required_columns(df.columns, REQUIRED_COLUMNS)
    return df.select(
        F.col("pl_name").cast("string").alias("pl_name"),
        F.col("hostname").cast("string").alias("hostname"),
        F.col("discoverymethod").cast("string").alias("discoverymethod"),
        F.col("disc_year").cast("int").alias("disc_year"),
        F.col("disc_facility").cast("string").alias("disc_facility"),
        F.col("pl_orbper").cast("double").alias("pl_orbper"),
        F.col("pl_rade").cast("double").alias("pl_rade"),
        F.col("pl_bmasse").cast("double").alias("pl_bmasse"),
        F.col("pl_eqt").cast("double").alias("pl_eqt"),
        F.col("pl_orbsmax").cast("double").alias("pl_orbsmax"),
        F.col("pl_orbeccen").cast("double").alias("pl_orbeccen"),
        F.col("st_teff").cast("double").alias("st_teff"),
        F.col("st_rad").cast("double").alias("st_rad"),
        F.col("st_mass").cast("double").alias("st_mass"),
        F.col("sy_dist").cast("double").alias("sy_dist"),
        F.col("sy_vmag").cast("double").alias("sy_vmag"),
    )


def build_bronze_dataframe(raw_df: DataFrame, bundle_env: str, source_url: str) -> DataFrame:
    """Normalize schema, validate required columns, and append Bronze audit metadata."""
    normalized_df = normalize_raw_columns(raw_df)

    env = bundle_env if bundle_env in {"dev", "staging", "prod"} else "dev"
    audit_meta = build_audit_metadata(
        environment=env,
        bundle_name="exoplanet_catalog",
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

    target_bronze_table = f"{cfg.catalog}.{cfg.bronze_schema}.exoplanets"

    ctx = create_task_context(
        job_name="exoplanet_catalog_pipeline_job",
        task_name="01_ingest_bronze",
        environment=cfg.bundle_env,
        catalog=cfg.catalog,
    )
    ctx.logger.banner(
        title="Ingest NASA Exoplanet Archive into Bronze",
        metadata={
            "Source URL": cfg.source_url,
            "Landing Volume Dir": cfg.landing_volume_dir,
            "Target Bronze Table": target_bronze_table,
        },
    )

    with ctx.logger.step(f"Download external dataset from {cfg.source_url}"):
        local_path = download_external_dataset(cfg.source_url, cfg.landing_volume_dir)
        ctx.logger.info(f"Landed external dataset at: {local_path}")

    with ctx.logger.step(f"Read landed dataset {local_path} and normalize schema"):
        if local_path.lower().endswith(".parquet"):
            raw_df = ctx.spark.read.parquet(local_path)
        else:
            raw_df = (
                ctx.spark.read.option("header", "true")
                .option("mode", "PERMISSIVE")
                .csv(local_path)
            )
        bronze_df = build_bronze_dataframe(raw_df, cfg.bundle_env, cfg.source_url)

    write_delta_table(ctx, bronze_df, target_bronze_table, mode="overwrite", overwrite_schema=True)
    ctx.logger.info(f"Bronze ingestion finished: {target_bronze_table}")


if __name__ == "__main__":
    main()

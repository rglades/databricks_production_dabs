# Databricks notebook source
"""Task 02 — Silver Spark ETL: Clean, classify, and enrich exoplanets using native Spark SQL."""

from __future__ import annotations

import sys
from pathlib import Path

# Import shared `dab_common` directly from the Unity Catalog Volume (or local `common/` in unit tests)
_COMMON_VOLUME_ROOT = "/Volumes/workspace/default/common"
if Path(_COMMON_VOLUME_ROOT, "dab_common").is_dir() and _COMMON_VOLUME_ROOT not in sys.path:
    sys.path.insert(0, _COMMON_VOLUME_ROOT)

from dab_common.orchestration import create_task_context, write_delta_table
from pydantic import BaseModel, Field
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class SilverTaskConfig(BaseModel):
    """Validated runtime parameters for the 02_transform_silver task."""

    catalog: str = Field(min_length=1)
    bronze_schema: str = Field(min_length=1)
    silver_schema: str = Field(min_length=1)
    bundle_env: str = Field(default="dev", pattern="^(dev|staging|prod)$")


def build_silver_dataframe(bronze_df: DataFrame) -> DataFrame:
    """Clean, deduplicate, and classify exoplanets using native Spark SQL expressions."""
    cleaned_df = bronze_df.filter(
        F.col("pl_name").isNotNull() & (F.trim(F.col("pl_name")) != "")
    ).dropDuplicates(["pl_name"])

    planet_type_expr = (
        F.when(
            F.col("pl_rade").isNull(),
            F.when(F.col("pl_bmasse") > 100.0, F.lit("Gas Giant"))
            .when(F.col("pl_bmasse") >= 2.0, F.lit("Mini-Neptune"))
            .otherwise(F.lit("Unknown")),
        )
        .when(
            F.col("pl_rade") < 1.6,
            F.when(F.col("pl_bmasse") > 1.5, F.lit("Super-Earth")).otherwise(F.lit("Rocky")),
        )
        .when(
            F.col("pl_rade") < 4.0,
            F.when(F.col("pl_eqt") > 1000.0, F.lit("Hot Neptune")).otherwise(
                F.lit("Mini-Neptune")
            ),
        )
        .when(
            F.col("pl_rade") < 15.0,
            F.when(F.col("pl_eqt") > 1000.0, F.lit("Hot Jupiter"))
            .when(F.col("pl_bmasse") > 50.0, F.lit("Gas Giant"))
            .otherwise(F.lit("Ice Giant / Sub-Saturn")),
        )
        .otherwise(F.lit("Brown Dwarf Candidate"))
    )

    stellar_class_expr = (
        F.when(F.col("st_teff").isNull(), F.lit("Unknown"))
        .when(F.col("st_teff") > 30000.0, F.lit("O-type"))
        .when(F.col("st_teff") > 10000.0, F.lit("B-type"))
        .when(F.col("st_teff") > 7500.0, F.lit("A-type"))
        .when(F.col("st_teff") > 6000.0, F.lit("F-type"))
        .when(F.col("st_teff") > 5200.0, F.lit("G-type"))
        .when(F.col("st_teff") > 3700.0, F.lit("K-type"))
        .otherwise(F.lit("M-type (Red Dwarf)"))
    )

    in_habitable_zone_expr = F.when(F.col("pl_eqt").isNull(), F.lit(None).cast("boolean")).otherwise(
        (F.col("pl_eqt") >= 200.0) & (F.col("pl_eqt") <= 310.0)
    )

    temperature_rating_expr = (
        F.when(F.col("pl_eqt").isNull(), F.lit("Unknown"))
        .when(F.col("pl_eqt") < 200.0, F.lit("Cold"))
        .when(F.col("pl_eqt") <= 310.0, F.lit("Habitable"))
        .when(F.col("pl_eqt") <= 600.0, F.lit("Warm"))
        .otherwise(F.lit("Hot"))
    )

    return cleaned_df.withColumns(
        {
            "planet_type": planet_type_expr,
            "stellar_class": stellar_class_expr,
            "in_habitable_zone": in_habitable_zone_expr,
            "temperature_rating": temperature_rating_expr,
            "planet_mass_jupiter_masses": F.round(F.col("pl_bmasse") / F.lit(317.8), 4),
            "_silver_processed_at_utc": F.current_timestamp(),
        }
    )


def main() -> None:
    dbutils.widgets.text("catalog", "workspace")
    dbutils.widgets.text("bronze_schema", "bronze_dev")
    dbutils.widgets.text("silver_schema", "silver_dev")
    dbutils.widgets.text("bundle_env", "dev")

    cfg = SilverTaskConfig(
        catalog=dbutils.widgets.get("catalog"),
        bronze_schema=dbutils.widgets.get("bronze_schema"),
        silver_schema=dbutils.widgets.get("silver_schema"),
        bundle_env=dbutils.widgets.get("bundle_env"),
    )

    bronze_table = f"{cfg.catalog}.{cfg.bronze_schema}.exoplanets"
    silver_table = f"{cfg.catalog}.{cfg.silver_schema}.exoplanets"

    ctx = create_task_context(
        job_name="exoplanet_catalog_pipeline_job",
        task_name="02_transform_silver",
        environment=cfg.bundle_env,
        catalog=cfg.catalog,
    )
    ctx.logger.banner(
        title="Enrich & Classify Exoplanets (Silver)",
        metadata={
            "Source Bronze Table": bronze_table,
            "Target Silver Table": silver_table,
        },
    )

    with ctx.logger.step(f"Read Bronze table {bronze_table} and apply Spark SQL enrichments"):
        bronze_df = ctx.spark.read.table(bronze_table)
        silver_df = build_silver_dataframe(bronze_df)

    write_delta_table(ctx, silver_df, silver_table, mode="overwrite", overwrite_schema=True)
    ctx.logger.info(f"Silver transformation finished: {silver_table}")


if __name__ == "__main__":
    main()

# Databricks notebook source
"""Task 03 — Gold Spark ETL: Aggregate Silver exoplanet data into multi-dimensional analytics tables."""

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


class GoldTaskConfig(BaseModel):
    """Validated runtime parameters for the 03_aggregate_gold task."""

    catalog: str = Field(min_length=1)
    silver_schema: str = Field(min_length=1)
    gold_schema: str = Field(min_length=1)
    bundle_env: str = Field(default="dev", pattern="^(dev|staging|prod)$")


def aggregate_by_discovery_method(silver_df: DataFrame) -> DataFrame:
    """Aggregate exoplanet populations by discovery technique."""
    return (
        silver_df.groupBy("discoverymethod")
        .agg(
            F.count("*").alias("total_planets"),
            F.round(F.avg(F.col("pl_rade")), 2).alias("avg_radius_earth_radii"),
            F.round(F.avg(F.col("pl_bmasse")), 2).alias("avg_mass_earth_masses"),
            F.round(F.avg(F.col("planet_mass_jupiter_masses")), 4).alias("avg_mass_jupiter_masses"),
            F.round(F.avg(F.col("pl_eqt")), 2).alias("avg_equilibrium_temperature_k"),
            F.round(F.min(F.col("pl_eqt")), 2).alias("min_equilibrium_temperature_k"),
            F.round(F.max(F.col("pl_eqt")), 2).alias("max_equilibrium_temperature_k"),
            F.round(F.avg(F.col("pl_orbper")), 2).alias("avg_orbital_period_days"),
            F.round(F.avg(F.col("pl_orbeccen")), 4).alias("avg_eccentricity"),
        )
        .withColumn("_gold_updated_at_utc", F.current_timestamp())
    )


def aggregate_by_planet_type(silver_df: DataFrame) -> DataFrame:
    """Aggregate exoplanet populations by planet type classification."""
    return (
        silver_df.groupBy("planet_type")
        .agg(
            F.count("*").alias("total_planets"),
            F.round(F.avg(F.col("pl_rade")), 2).alias("avg_radius_earth_radii"),
            F.round(F.avg(F.col("pl_bmasse")), 2).alias("avg_mass_earth_masses"),
            F.round(F.avg(F.col("planet_mass_jupiter_masses")), 4).alias("avg_mass_jupiter_masses"),
            F.round(F.avg(F.col("pl_eqt")), 2).alias("avg_equilibrium_temperature_k"),
            F.round(F.avg(F.col("pl_orbper")), 2).alias("avg_orbital_period_days"),
            F.round(F.avg(F.col("pl_orbeccen")), 4).alias("avg_eccentricity"),
            F.round(F.avg(F.col("sy_dist")), 2).alias("avg_distance_parsecs"),
            F.round(F.avg(F.col("sy_vmag")), 2).alias("avg_stellar_magnitude"),
        )
        .withColumn("_gold_updated_at_utc", F.current_timestamp())
    )


def aggregate_by_stellar_class(silver_df: DataFrame) -> DataFrame:
    """Aggregate exoplanet populations by host star spectral class."""
    return (
        silver_df.groupBy("stellar_class")
        .agg(
            F.count("*").alias("total_planets"),
            F.round(F.avg(F.col("pl_rade")), 2).alias("avg_planet_radius_earth_radii"),
            F.round(F.avg(F.col("pl_bmasse")), 2).alias("avg_planet_mass_earth_masses"),
            F.round(F.avg(F.col("pl_eqt")), 2).alias("avg_planet_temperature_k"),
            F.round(F.avg(F.col("st_teff")), 2).alias("avg_stellar_temperature_k"),
            F.round(F.avg(F.col("st_rad")), 4).alias("avg_stellar_radius_solar_radii"),
            F.round(F.avg(F.col("st_mass")), 4).alias("avg_stellar_mass_solar_masses"),
        )
        .withColumn("_gold_updated_at_utc", F.current_timestamp())
    )


def aggregate_by_habitable_zone(silver_df: DataFrame) -> DataFrame:
    """Aggregate exoplanets by habitable zone status and temperature rating."""
    return (
        silver_df.groupBy("temperature_rating")
        .agg(
            F.count("*").alias("total_planets"),
            F.round(F.avg(F.col("pl_rade")), 2).alias("avg_radius_earth_radii"),
            F.round(F.avg(F.col("pl_eqt")), 2).alias("avg_equilibrium_temperature_k"),
            F.round(F.avg(F.col("pl_orbper")), 2).alias("avg_orbital_period_days"),
            F.round(F.avg(F.col("pl_orbeccen")), 4).alias("avg_eccentricity"),
            F.round(F.avg(F.col("sy_dist")), 2).alias("avg_distance_parsecs"),
        )
        .withColumn("_gold_updated_at_utc", F.current_timestamp())
    )


def aggregate_by_discovery_year(silver_df: DataFrame) -> DataFrame:
    """Aggregate exoplanet discoveries by year (temporal trend analysis)."""
    return (
        silver_df.groupBy("disc_year")
        .agg(
            F.count("*").alias("total_discoveries"),
            F.round(F.avg(F.col("pl_rade")), 2).alias("avg_radius_earth_radii"),
            F.round(F.avg(F.col("pl_bmasse")), 2).alias("avg_mass_earth_masses"),
            F.round(F.avg(F.col("pl_eqt")), 2).alias("avg_equilibrium_temperature_k"),
            F.round(F.avg(F.col("pl_orbper")), 2).alias("avg_orbital_period_days"),
        )
        .withColumn("_gold_updated_at_utc", F.current_timestamp())
    )


def aggregate_by_discovery_facility(silver_df: DataFrame) -> DataFrame:
    """Aggregate exoplanet discoveries by telescope/facility."""
    return (
        silver_df.groupBy("disc_facility")
        .agg(
            F.count("*").alias("total_discoveries"),
            F.round(F.avg(F.col("pl_rade")), 2).alias("avg_radius_earth_radii"),
            F.round(F.avg(F.col("pl_eqt")), 2).alias("avg_equilibrium_temperature_k"),
            F.round(F.avg(F.col("pl_orbper")), 2).alias("avg_orbital_period_days"),
        )
        .orderBy(F.col("total_discoveries").desc())
        .withColumn("_gold_updated_at_utc", F.current_timestamp())
    )


def main() -> None:
    dbutils.widgets.text("catalog", "workspace")
    dbutils.widgets.text("silver_schema", "silver_dev")
    dbutils.widgets.text("gold_schema", "gold_dev")
    dbutils.widgets.text("bundle_env", "dev")

    cfg = GoldTaskConfig(
        catalog=dbutils.widgets.get("catalog"),
        silver_schema=dbutils.widgets.get("silver_schema"),
        gold_schema=dbutils.widgets.get("gold_schema"),
        bundle_env=dbutils.widgets.get("bundle_env"),
    )

    silver_table = f"{cfg.catalog}.{cfg.silver_schema}.exoplanets"
    gold_prefix = f"{cfg.catalog}.{cfg.gold_schema}"

    ctx = create_task_context(
        job_name="exoplanet_catalog_pipeline_job",
        task_name="03_aggregate_gold",
        environment=cfg.bundle_env,
        catalog=cfg.catalog,
    )
    ctx.logger.banner(
        title="Aggregate Silver Exoplanets into Gold Analytics",
        metadata={
            "Source Silver Table": silver_table,
            "Target Gold Schema": gold_prefix,
        },
    )

    with ctx.logger.step(f"Read Silver table {silver_table} and compute Gold aggregations"):
        silver_df = ctx.spark.read.table(silver_table)

    aggregations = [
        ("Aggregate by discovery method", "exoplanet_by_discovery_method", aggregate_by_discovery_method),
        ("Aggregate by planet type classification", "exoplanet_by_planet_type", aggregate_by_planet_type),
        ("Aggregate by stellar spectral class", "exoplanet_by_stellar_class", aggregate_by_stellar_class),
        ("Aggregate by habitable zone / temperature rating", "exoplanet_by_habitable_zone", aggregate_by_habitable_zone),
        ("Aggregate by discovery year (temporal trend)", "exoplanet_by_discovery_year", aggregate_by_discovery_year),
        ("Aggregate by discovery facility", "exoplanet_by_discovery_facility", aggregate_by_discovery_facility),
    ]

    for step_desc, table_name, agg_fn in aggregations:
        with ctx.logger.step(step_desc):
            gold_df = agg_fn(silver_df)
            write_delta_table(
                ctx,
                gold_df,
                f"{gold_prefix}.{table_name}",
                mode="overwrite",
                overwrite_schema=True,
            )

    ctx.logger.info("Gold aggregation finished: all 6 Gold tables written")


if __name__ == "__main__":
    main()

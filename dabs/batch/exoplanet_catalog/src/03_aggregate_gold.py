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
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def aggregate_by_discovery_method(silver_df: DataFrame) -> DataFrame:
    """Aggregate exoplanet populations by discovery technique."""
    return (
        silver_df.groupby("discoverymethod")
        .agg(
            F.count("*").alias("total_planets"),
            F.round(F.avg(F.col("pl_rade")), 2).alias("avg_radius_earth_radii"),
            F.round(F.avg(F.col("pl_bmasse")), 2).alias("avg_mass_jupiter_masses"),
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
        silver_df.groupby("planet_type")
        .agg(
            F.count("*").alias("total_planets"),
            F.round(F.avg(F.col("pl_rade")), 2).alias("avg_radius_earth_radii"),
            F.round(F.avg(F.col("pl_bmasse")), 2).alias("avg_mass_jupiter_masses"),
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
        silver_df.groupby("stellar_class")
        .agg(
            F.count("*").alias("total_planets"),
            F.round(F.avg(F.col("pl_rade")), 2).alias("avg_planet_radius_earth_radii"),
            F.round(F.avg(F.col("pl_bmasse")), 2).alias("avg_planet_mass_jupiter_masses"),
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
        silver_df.groupby("temperature_rating")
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
        silver_df.groupby("disc_year")
        .agg(
            F.count("*").alias("total_discoveries"),
            F.round(F.avg(F.col("pl_rade")), 2).alias("avg_radius_earth_radii"),
            F.round(F.avg(F.col("pl_bmasse")), 2).alias("avg_mass_jupiter_masses"),
            F.round(F.avg(F.col("pl_eqt")), 2).alias("avg_equilibrium_temperature_k"),
            F.round(F.avg(F.col("pl_orbper")), 2).alias("avg_orbital_period_days"),
        )
        .withColumn("_gold_updated_at_utc", F.current_timestamp())
    )


def aggregate_by_discovery_facility(silver_df: DataFrame) -> DataFrame:
    """Aggregate exoplanet discoveries by telescope/facility."""
    return (
        silver_df.groupby("disc_facility")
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

    catalog = dbutils.widgets.get("catalog")
    silver_schema = dbutils.widgets.get("silver_schema")
    gold_schema = dbutils.widgets.get("gold_schema")
    bundle_env = dbutils.widgets.get("bundle_env")

    silver_table = f"{catalog}.{silver_schema}.exoplanet_silver"
    gold_prefix = f"{catalog}.{gold_schema}"

    ctx = create_task_context(
        job_name="exoplanet_catalog_pipeline_job",
        task_name="03_aggregate_gold",
        environment=bundle_env,
        catalog=catalog,
    )
    ctx.logger.banner(
        title="Aggregate Silver Exoplanets into Gold Analytics",
        metadata={
            "Source Silver Table": silver_table,
            "Target Gold Tables": [gold_prefix + ".exoplanet_by_discovery_method", gold_prefix + ".exoplanet_by_planet_type"],
        },
    )

    with ctx.logger.step(f"Read Silver table {silver_table} and compute Gold aggregations"):
        silver_df = ctx.spark.read.table(silver_table)

    with ctx.logger.step("Aggregate by discovery method"):
        gold_by_method = aggregate_by_discovery_method(silver_df)
        write_delta_table(
            ctx, gold_by_method, f"{gold_prefix}.exoplanet_by_discovery_method",
            mode="overwrite", overwrite_schema=True,
        )

    with ctx.logger.step("Aggregate by planet type classification"):
        gold_by_type = aggregate_by_planet_type(silver_df)
        write_delta_table(
            ctx, gold_by_type, f"{gold_prefix}.exoplanet_by_planet_type",
            mode="overwrite", overwrite_schema=True,
        )

    with ctx.logger.step("Aggregate by stellar spectral class"):
        gold_by_star = aggregate_by_stellar_class(silver_df)
        write_delta_table(
            ctx, gold_by_star, f"{gold_prefix}.exoplanet_by_stellar_class",
            mode="overwrite", overwrite_schema=True,
        )

    with ctx.logger.step("Aggregate by habitable zone / temperature rating"):
        gold_by_hz = aggregate_by_habitable_zone(silver_df)
        write_delta_table(
            ctx, gold_by_hz, f"{gold_prefix}.exoplanet_by_habitable_zone",
            mode="overwrite", overwrite_schema=True,
        )

    with ctx.logger.step("Aggregate by discovery year (temporal trend)"):
        gold_by_year = aggregate_by_discovery_year(silver_df)
        write_delta_table(
            ctx, gold_by_year, f"{gold_prefix}.exoplanet_by_discovery_year",
            mode="overwrite", overwrite_schema=True,
        )

    with ctx.logger.step("Aggregate by discovery facility"):
        gold_by_facility = aggregate_by_discovery_facility(silver_df)
        write_delta_table(
            ctx, gold_by_facility, f"{gold_prefix}.exoplanet_by_discovery_facility",
            mode="overwrite", overwrite_schema=True,
        )

    ctx.logger.info("Gold aggregation finished: all 5 Gold tables written")


if __name__ == "__main__":
    main()

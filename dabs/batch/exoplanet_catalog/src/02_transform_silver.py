# Databricks notebook source
"""Task 02 — Silver Spark ETL: Enrich, classify, and derive planetary features using pandas UDFs."""

from __future__ import annotations

import sys
from pathlib import Path

# Import shared `dab_common` directly from the Unity Catalog Volume (or local `common/` in unit tests)
_COMMON_VOLUME_ROOT = "/Volumes/workspace/default/common"
if Path(_COMMON_VOLUME_ROOT, "dab_common").is_dir() and _COMMON_VOLUME_ROOT not in sys.path:
    sys.path.insert(0, _COMMON_VOLUME_ROOT)

from dab_common.orchestration import create_task_context, write_delta_table
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    UDF,
    ArrayType,
    cast,
    col,
    lit,
    round,
    udf as spark_udf,
)

# ─── Pandas UDFs for complex planetary classification ──────────────────────────

def classify_planet_type(row: pd.Series) -> str:
    """Classify a planet by type using the Fulton gap radius classification.

    Uses multi-criteria logic combining radius, mass, and equilibrium temperature:
      - Rocky/Super-Earth: R < 1.6 R⊕ AND M < 2 M⊕
      - Mini-Neptune: R > 1.6 AND < 4.0 R⊕
      - Gas Giant: M > 5 M_J (or R > 4.0 R⊕ if mass unknown)
      - Hot Jupiter: R > 1.6 R⊕ AND T_eq > 300 K
      - Ice Giant: R between 4-15 R⊕ AND M < 20 M_J
      - Unknown: if insufficient data
    """
    rade = float(row["pl_rade"]) if pd.notna(row.get("pl_rade")) else None
    bmasse = float(row["pl_bmasse"]) if pd.notna(row.get("pl_bmasse")) else None
    eqt = float(row["pl_eqt"]) if pd.notna(row.get("pl_eqt")) else None

    # Handle unknown radius
    if rade is None:
        if bmasse is not None and bmasse > 5.0:
            return "Gas Giant"
        elif bmasse is not None and 2.0 <= bmasse < 5.0:
            return "Mini-Neptune"
        else:
            return "Unknown"

    # Hot Jupiter flag (close-in, hot gas giant)
    is_hot_jupiter = eqt is not None and eqt > 300.0

    if rade < 1.6:
        # Rocky / Super-Earth regime (Fulton gap at ~1.6 R_Earth)
        if bmasse is not None and bmasse > 0.5:
            return "Super-Earth" if rade < 2.5 else "Super-Earth / Mini-Neptune"
        else:
            return "Rocky"
    elif rade < 4.0:
        # Transit / Mini-Neptune regime
        if is_hot_jupiter:
            return "Hot Jupiter"
        elif rade < 2.5 and bmasse is not None and bmasse > 0.1:
            return "Mini-Neptune"
        else:
            return "Mini-Neptune / Sub-Neptune"
    elif rade < 15.0:
        # Gas Giant / Ice Giant regime
        if bmasse is not None and bmasse > 10.0:
            return "Gas Giant"
        else:
            return "Ice Giant / Sub-Saturn"
    else:
        # Very massive or extended object (brown dwarf / star-like)
        return "Brown Dwarf Candidate"


def compute_orbital_energy(row: pd.Series) -> dict | None:
    """Compute gravitational binding energy and orbital characteristics.

    Returns dict with keys: {
        'semi_major_axis_au': semi-major axis in AU (from pl_orbsmax),
        'orbital_period_days': orbital period,
        'eccentricity': orbital eccentricity,
    } or None if insufficient data.
    """
    orb_per = float(row["pl_orbper"]) if pd.notna(row.get("pl_orbper")) else None
    orb_max = float(row["pl_orbsmax"]) if pd.notna(row.get("pl_orbsmax")) else None
    ecc = float(row["pl_orbeccen"]) if pd.notna(row.get("pl_orbeccen")) else None

    if orb_per is None or orb_max is None:
        return None

    # Approximate semi-major axis from maximum orbital separation (circular approximation)
    a_au = orb_max  # pl_orbsmax is in AU

    return {
        "semi_major_axis_au": round(a_au, 4),
        "orbital_period_days": round(orb_per, 2),
        "eccentricity": ecc if ecc is not None else 0.0,
    }


def classify_stellar_class(row: pd.Series) -> str | None:
    """Classify host star spectral type from effective temperature (T_eff in K).

    Using standard main-sequence stellar classification:
      O > 30,000 K | B 10,000-30,000 | A 7,500-10,000
      F 6,000-7,500 | G 5,200-6,000 | K 3,700-5,200
      M < 3,700 K (dwarf / red dwarf)
    """
    teff = float(row["st_teff"]) if pd.notna(row.get("st_teff")) else None
    if teff is None:
        return "Unknown"

    if teff > 30_000:
        return "O-type"
    elif teff > 10_000:
        return "B-type"
    elif teff > 7_500:
        return "A-type"
    elif teff > 6_000:
        return "F-type"
    elif teff > 5_200:
        return "G-type"
    elif teff > 3_700:
        return "K-type"
    else:
        return "M-type (Red Dwarf)"


def flag_habitable_zone(row: pd.Series) -> dict | None:
    """Flag potential habitable zone candidates using equilibrium temperature.

    Habitable Zone (Conservative): T_eq between 200 K and 310 K
    Returns dict with keys: {
        'in_habitable_zone': bool,
        'temperature_rating': str ("Cold", "Habitable", "Warm", "Hot")
    } or None if temperature unknown.
    """
    eqt = float(row["pl_eqt"]) if pd.notna(row.get("pl_eqt")) else None
    if eqt is None:
        return None

    if 200 <= eqt <= 310:
        temperature_rating = "Habitable"
    elif eqt < 200:
        temperature_rating = "Cold"
    elif eqt <= 600:
        temperature_rating = "Warm"
    else:
        temperature_rating = "Hot"

    return {
        "in_habitable_zone": (200 <= eqt <= 310),
        "temperature_rating": temperature_rating,
    }


# ─── Spark Integration ────────────────────────────────────────────────────────

def build_silver_dataframe(bronze_df: DataFrame) -> DataFrame:
    """Apply complex planetary transformations using pandas UDFs + Spark optimizations."""

    # Register pandas UDFs
    pd_planet_type_udf = spark_udf(
        classify_planet_type,
        return_type=spark_udf.returnType("string"),
    )

    pd_orbital_energy_udf = spark_udf(
        compute_orbital_energy,
        return_type=spark_udf.returnType("array"),
    )

    pd_stellar_class_udf = spark_udf(
        classify_stellar_class,
        return_type=spark_udf.returnType("string"),
    )

    pd_habitable_zone_udf = spark_udf(
        flag_habitable_zone,
        return_type=spark_udf.returnType("array"),
    )

    # Apply UDFs as array columns first (for null-safe handling)
    enriched_df = bronze_df.withColumn("planet_type_raw", pd_planet_type_udf(
        col("pl_name"), col("hostname"), col("discoverymethod"), col("disc_year"),
        col("pl_orbper"), col("pl_rade"), col("pl_bmasse"),
        col("pl_eqt"), col("pl_orbsmax"), col("pl_orbeccen")
    ))

    enriched_df = enriched_df.withColumn(
        "orbital_energy_raw", pd_orbital_energy_udf(
            col("pl_name"), col("hostname"), col("discoverymethod"), col("disc_year"),
            col("pl_orbper"), col("pl_rade"), col("pl_bmasse"),
            col("pl_eqt"), col("pl_orbsmax"), col("pl_orbeccen")
        )
    )

    enriched_df = enriched_df.withColumn(
        "stellar_class_raw", pd_stellar_class_udf(col("pl_name"), col("hostname"),
            col("discoverymethod"), col("disc_year"),
            col("pl_orbper"), col("pl_rade"), col("pl_bmasse"),
            col("pl_eqt"), col("pl_orbsmax"), col("pl_orbeccen"),
            col("st_teff")
        )
    )

    enriched_df = enriched_df.withColumn(
        "habitable_zone_raw", pd_habitable_zone_udf(col("pl_name"), col("hostname"),
            col("discoverymethod"), col("disc_year"),
            col("pl_orbper"), col("pl_rade"), col("pl_bmasse"),
            col("pl_eqt"), col("pl_orbsmax"), col("pl_orbeccen")
        )
    )

    # Extract scalar values from array columns (pandas UDF returns dict → Array)
    enriched_df = enriched_df.withColumn(
        "planet_type", 
        cast(enriched_df["planet_type_raw"].explode(), "string")
    )

    enriched_df = enriched_df.withColumn(
        "semi_major_axis_au", 
        cast(enriched_df["orbital_energy_raw"].explode(), "double")
    )

    enriched_df = enriched_df.withColumn(
        "orbital_period_days", 
        cast(enriched_df["orbital_energy_raw"].explode(), "double")
    )

    enriched_df = enriched_df.withColumn(
        "eccentricity", 
        cast(enriched_df["orbital_energy_raw"].explode(), "double")
    )

    enriched_df = enriched_df.withColumn(
        "stellar_class", 
        cast(enriched_df["stellar_class_raw"].explode(), "string")
    )

    enriched_df = enriched_df.withColumn(
        "in_habitable_zone", 
        cast(enriched_df["habitable_zone_raw"].explode(), "boolean")
    )

    enriched_df = enriched_df.withColumn(
        "temperature_rating", 
        cast(enriched_df["habitable_zone_raw"].explode(), "string")
    )

    # Derived columns via standard Spark functions (no UDF needed)
    enriched_df = enriched_df.withColumn(
        "planet_mass_earth_masses", 
        round(col("pl_bmasse") * 318, 2) if "pl_bmasse" in enriched_df.columns else col("pl_bmasse")
    )

    enriched_df = enriched_df.withColumn(
        "habitable_zone_flag", 
        round(col("pl_eqt"), 0) if col("pl_eqt").isNotNull() else None
    )

    # Add Silver audit metadata
    enriched_df = enriched_df.withColumn(
        "_silver_processed_at_utc", F.current_timestamp()
    )

    return enriched_df


def main() -> None:
    dbutils.widgets.text("catalog", "workspace")
    dbutils.widgets.text("bronze_schema", "bronze_dev")
    dbutils.widgets.text("silver_schema", "silver_dev")
    dbutils.widgets.text("bundle_env", "dev")

    catalog = dbutils.widgets.get("catalog")
    bronze_schema = dbutils.widgets.get("bronze_schema")
    silver_schema = dbutils.widgets.get("silver_schema")
    bundle_env = dbutils.widgets.get("bundle_env")

    bronze_table = f"{catalog}.{bronze_schema}.exoplanet_triples"
    silver_table = f"{catalog}.{silver_schema}.exoplanet_silver"

    ctx = create_task_context(
        job_name="exoplanet_catalog_pipeline_job",
        task_name="02_transform_silver",
        environment=bundle_env,
        catalog=catalog,
    )
    ctx.logger.banner(
        title="Enrich & Classify Exoplanets (Silver)",
        metadata={
            "Source Bronze Table": bronze_table,
            "Target Silver Table": silver_table,
        },
    )

    with ctx.logger.step(
        f"Read Bronze table {bronze_table} and apply planetary UDFs + derived features"
    ):
        bronze_df = ctx.spark.read.table(bronze_table)
        silver_df = build_silver_dataframe(bronze_df)

    write_delta_table(ctx, silver_df, silver_table, mode="overwrite", overwrite_schema=True)
    ctx.logger.info(f"Silver transformation finished: {silver_table}")


if __name__ == "__main__":
    main()

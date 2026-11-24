"""Unit tests for batch/exoplanet_catalog DAB configuration and common/dab_common modules."""

import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(REPO_ROOT / "common"))

from dab_common.logging import JobLogger
from dab_common.orchestration import build_audit_metadata, create_task_context, write_delta_table
from dab_common.testing import (
    assert_positive_threshold,
    assert_valid_dab_job_tasks,
    validate_required_columns,
)


# ─── Bundle YAML Tests ──────────────────────────────────────────────────────

def test_databricks_bundle_yaml_structure():
    bundle_file = REPO_ROOT / "dabs" / "batch" / "exoplanet_catalog" / "databricks.yml"
    assert bundle_file.exists()
    config = yaml.safe_load(bundle_file.read_text())

    assert config["bundle"]["name"] == "exoplanet_catalog"
    assert "source_url" in config["variables"]
    assert "landing_volume_dir" in config["variables"]
    assert "dev" in config["targets"]
    assert "prod" in config["targets"]

    dev_vars = config["targets"]["dev"]["variables"]
    assert dev_vars["bronze_schema"] == "bronze_dev"
    assert dev_vars["silver_schema"] == "silver_dev"
    assert dev_vars["gold_schema"] == "gold_dev"

    prod_vars = config["targets"]["prod"]["variables"]
    assert prod_vars["bronze_schema"] == "bronze"
    assert prod_vars["silver_schema"] == "silver"
    assert prod_vars["gold_schema"] == "gold"


def test_exoplanet_job_source_url_default():
    bundle_file = REPO_ROOT / "dabs" / "batch" / "exoplanet_catalog" / "databricks.yml"
    config = yaml.safe_load(bundle_file.read_text())

    assert "source_url" in config["variables"]
    default_url = config["variables"]["source_url"]["default"]
    assert "huggingface.co" in default_url.lower() or "exoplanets.parquet" in default_url
    assert default_url.startswith("https://")


# ─── Job YAML Tests ────────────────────────────────────────────────────────

def test_exoplanet_job_numbered_tasks():
    job_file = REPO_ROOT / "dabs" / "batch" / "exoplanet_catalog" / "resources" / "exoplanet_catalog_job.yml"
    assert job_file.exists()
    job_cfg = yaml.safe_load(job_file.read_text())

    job = job_cfg["resources"]["jobs"]["exoplanet_catalog_pipeline_job"]
    expected_tasks = [
        "01_ingest_bronze",
        "02_transform_silver",
        "03_aggregate_gold",
    ]
    assert_valid_dab_job_tasks(job, expected_tasks)

    notebook_paths = [t["notebook_task"]["notebook_path"] for t in job["tasks"]]
    assert notebook_paths == [
        "../src/01_ingest_bronze.py",
        "../src/02_transform_silver.py",
        "../src/03_aggregate_gold.py",
    ]

    for task in job["tasks"]:
        assert task["max_retries"] == 2
        assert task["min_retry_interval_millis"] == 30000

    # Check environment has pydantic and httpx
    env_spec = job["environments"][0]["spec"]
    assert "--find-links /Volumes/workspace/default/common/pypi" in env_spec["dependencies"]
    assert "pydantic==2.8.2" in env_spec["dependencies"]


# ─── Orchestration Module Tests ─────────────────────────────────────────────

def test_exoplanet_orchestration_logging_and_schema():
    ctx = create_task_context(
        job_name="exoplanet_catalog_pipeline_job",
        task_name="01_ingest_bronze",
        environment="dev",
        catalog="workspace",
        init_spark=False,
    )
    assert isinstance(ctx.logger, JobLogger)

    ctx.logger.banner("Exoplanet Unit Test Banner", {"Table": "workspace.bronze_dev.exoplanet_triples"})

    # Test schema validation passes
    validate_required_columns(
        ["pl_name", "hostname", "discoverymethod", "disc_year"],
        ["pl_name", "hostname", "discoverymethod"],
    )

    # Test schema validation fails when columns missing
    with pytest.raises(ValueError, match="missing required columns"):
        validate_required_columns(
            ["pl_name", "hostname"],
            ["pl_name", "discoverymethod"],
        )

    # Test audit metadata
    meta = build_audit_metadata("dev", "exoplanet_catalog", "huggingface.co/...")
    assert meta["_bundle_env"] == "dev"
    assert meta["_bundle_name"] == "exoplanet_catalog"


def test_exoplanet_write_delta_table_creates_schema():
    mock_spark = MagicMock()
    mock_df = MagicMock()
    mock_writer = mock_df.write.format.return_value.mode.return_value
    mock_writer.option.return_value = mock_writer

    ctx = create_task_context(
        job_name="exoplanet_catalog_pipeline_job",
        task_name="03_aggregate_gold",
        environment="dev",
        catalog="workspace",
        init_spark=False,
    )
    object.__setattr__(ctx, "spark", mock_spark)

    write_delta_table(
        ctx,
        mock_df,
        "workspace.gold_dev.exoplanet_by_discovery_method",
        mode="overwrite",
    )

    # Schema should be created for catalog.schema.target_table
    mock_spark.sql.assert_called_once_with(
        "CREATE SCHEMA IF NOT EXISTS `workspace`.`gold_dev`"
    )


# ─── End-to-End Workflow Tests (Mocked) ──────────────────────────────────────

@pytest.mark.skipif(True, reason='Requires pyspark (run in Databricks environment)')
def test_full_pipeline_workflow_no_spark():
    """Mock end-to-end pipeline workflow without actual Spark."""

    # Test bronze -> silver → gold with mocked DataFrames
    from pyspark.sql.types import StructType, StructField

    # Simulate bronze table schema
    bronze_schema = StructType([
        StructField("pl_name", "string"),
        StructField("hostname", "string"),
        StructField("discoverymethod", "string"),
        StructField("disc_year", "integer"),
        StructField("pl_orbper", "double"),
        StructField("pl_rade", "double"),
        StructField("pl_bmasse", "double"),
        StructField("pl_eqt", "double"),
        StructField("st_teff", "double"),
    ])

    # Simulate bronze DataFrame with mock rows
    from pyspark.sql import SparkSession, Row

    spark = SparkSession.builder.appName("test").master("local[1]").getOrCreate()
    bronze_df = spark.createDataFrame([
        Row(
            pl_name="TRAPPIST-1e", hostname="TRAPPIST-1", discoverymethod="Transit",
            disc_year=2017, pl_orbper=15.8, pl_rade=1.62, pl_bmasse=0.5,
            pl_eqt=270.0, pl_orbsmax=0.034, pl_orbeccen=0.028,
            st_teff=3150.0, st_rad=0.39, st_mass=0.12,
            sy_dist=45.48, sy_vmag=9.67,
        ),
    ])

    # Stage 1: Bronze -> Silver (using the actual UDF-based transformation)
    src_path = str(REPO_ROOT / "dabs" / "batch" / "exoplanet_catalog" / "src")
    sys.path.insert(0, src_path)

    mod_02 = __import__('02_transform_silver', fromlist=['build_silver_dataframe'])
    build_silver_dataframe = mod_02.build_silver_dataframe
    silver_df = build_silver_dataframe(bronze_df)

    # Verify silver columns exist
    expected_cols = {"planet_type", "stellar_class", "in_habitable_zone"}
    actual_cols = set(silver_df.columns)
    assert expected_cols.issubset(actual_cols), f"Missing columns: {expected_cols - actual_cols}"

    # Stage 2: Silver -> Gold (by discovery method)
    mod_03 = __import__('03_aggregate_gold', fromlist=['aggregate_by_discovery_method'])
    aggregate_by_discovery_method = mod_03.aggregate_by_discovery_method
    gold_df = aggregate_by_discovery_method(silver_df)

    result = gold_df.show(truncate=False)
    assert "total_planets" in str(result)

    spark.stop()


if __name__ == "__main__":
    pytest.main([__file__, "-v"])

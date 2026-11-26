"""Unit tests for batch/exoplanet_catalog DAB configuration and common/dab_common modules."""

import importlib.util
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(REPO_ROOT / "common"))

from dab_common.logging import JobLogger
from dab_common.orchestration import build_audit_metadata, create_task_context, write_delta_table
from dab_common.testing import assert_valid_dab_job_tasks, validate_required_columns


def _load_task_module(filename: str):
    path = REPO_ROOT / "dabs" / "batch" / "exoplanet_catalog" / "src" / filename
    spec = importlib.util.spec_from_file_location(filename.replace(".py", ""), path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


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

    default_url = config["variables"]["source_url"]["default"]
    assert default_url.startswith("https://exoplanetarchive.ipac.caltech.edu/TAP/sync")
    assert "pscomppars" in default_url
    assert "format=csv" in default_url


# ─── Job YAML Tests ────────────────────────────────────────────────────────


def test_exoplanet_job_numbered_tasks():
    job_file = (
        REPO_ROOT
        / "dabs"
        / "batch"
        / "exoplanet_catalog"
        / "resources"
        / "exoplanet_catalog_job.yml"
    )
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

    env_spec = job["environments"][0]["spec"]
    assert env_spec["environment_version"] == "4"
    assert "--find-links /Volumes/workspace/default/common/pypi" in env_spec["dependencies"]
    assert "pydantic==2.8.2" in env_spec["dependencies"]


# ─── Task Config & Helper Tests ────────────────────────────────────────────


def test_bronze_task_config_validation():
    pydantic = pytest.importorskip("pydantic")
    mod_01 = _load_task_module("01_ingest_bronze.py")
    cfg = mod_01.BronzeTaskConfig(
        catalog="workspace",
        bronze_schema="bronze_dev",
        source_url=mod_01.DEFAULT_SOURCE_URL,
        landing_volume_dir=mod_01.DEFAULT_LANDING_DIR,
        bundle_env="dev",
    )
    assert cfg.bundle_env == "dev"
    assert mod_01._resolve_landing_filename(cfg.source_url) == "nasa_exoplanets.csv"
    assert (
        mod_01._resolve_landing_filename("https://example.org/data/exoplanets.parquet")
        == "nasa_exoplanets.parquet"
    )

    with pytest.raises(pydantic.ValidationError):
        mod_01.BronzeTaskConfig(
            catalog="workspace",
            bronze_schema="bronze_dev",
            source_url="ftp://invalid-scheme/file.csv",
            landing_volume_dir=mod_01.DEFAULT_LANDING_DIR,
            bundle_env="dev",
        )


# ─── Orchestration Module Tests ────────────────────────────────────────────


def test_exoplanet_orchestration_logging_and_schema():
    ctx = create_task_context(
        job_name="exoplanet_catalog_pipeline_job",
        task_name="01_ingest_bronze",
        environment="dev",
        catalog="workspace",
        init_spark=False,
    )
    assert isinstance(ctx.logger, JobLogger)

    ctx.logger.banner("Exoplanet Unit Test Banner", {"Table": "workspace.bronze_dev.exoplanets"})

    validate_required_columns(
        ["pl_name", "hostname", "discoverymethod", "disc_year"],
        ["pl_name", "hostname", "discoverymethod"],
    )

    with pytest.raises(ValueError, match="missing required columns"):
        validate_required_columns(
            ["pl_name", "hostname"],
            ["pl_name", "discoverymethod"],
        )

    meta = build_audit_metadata("dev", "exoplanet_catalog", "exoplanetarchive.ipac.caltech.edu")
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

    mock_spark.sql.assert_called_once_with("CREATE SCHEMA IF NOT EXISTS `workspace`.`gold_dev`")

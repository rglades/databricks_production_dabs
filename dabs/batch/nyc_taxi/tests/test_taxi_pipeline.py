"""Unit tests for batch/nyc_taxi DAB configuration and common/dab_common modules."""

import sys
from pathlib import Path
from unittest.mock import MagicMock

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


def test_databricks_bundle_yaml_structure():
    bundle_file = REPO_ROOT / "dabs" / "batch" / "nyc_taxi" / "databricks.yml"
    assert bundle_file.exists()
    config = yaml.safe_load(bundle_file.read_text())

    assert config["bundle"]["name"] == "nyc_taxi"
    assert "source_url" in config["variables"]
    assert "landing_volume_dir" in config["variables"]
    assert "dev" in config["targets"]
    assert "prod" in config["targets"]
    assert config["targets"]["dev"]["workspace"]["host"] == "https://dbc-feeaafba-d526.cloud.databricks.com/"
    assert config["targets"]["dev"]["variables"]["bronze_schema"] == "bronze_dev"
    assert config["targets"]["dev"]["variables"]["silver_schema"] == "silver_dev"
    assert config["targets"]["dev"]["variables"]["gold_schema"] == "gold_dev"
    assert config["targets"]["prod"]["variables"]["bronze_schema"] == "bronze"


def test_numbered_job_tasks_retries_and_environment_config():
    job_file = REPO_ROOT / "dabs" / "batch" / "nyc_taxi" / "resources" / "nyc_taxi_job.yml"
    assert job_file.exists()
    job_cfg = yaml.safe_load(job_file.read_text())

    job = job_cfg["resources"]["jobs"]["nyc_taxi_pipeline_job"]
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
    assert "--find-links /Volumes/workspace/default/common/pypi" in env_spec["dependencies"]
    assert "pydantic==2.8.2" in env_spec["dependencies"]
    assert "httpx" in env_spec["dependencies"]


def test_common_orchestration_logging_and_schema_validation(capsys):
    ctx = create_task_context(
        job_name="nyc_taxi_pipeline_job",
        task_name="01_ingest_bronze",
        environment="dev",
        catalog="workspace",
        init_spark=False,
    )
    assert isinstance(ctx.logger, JobLogger)
    ctx.logger.banner("Unit Test Banner", {"Table": "workspace.bronze_dev.nyc_taxi_trips"})
    with ctx.logger.step("Validate required columns"):
        validate_required_columns(
            ["tpep_pickup_datetime", "tpep_dropoff_datetime", "trip_distance", "fare_amount", "pickup_zip"],
            ["trip_distance", "fare_amount", "pickup_zip"],
        )
    with pytest.raises(ValueError, match="missing required columns"):
        validate_required_columns(["trip_distance"], ["trip_distance", "fare_amount"])

    meta = build_audit_metadata("dev", "nyc_taxi", "samples.nyctaxi.trips")
    assert meta["_bundle_env"] == "dev"
    assert assert_positive_threshold(10.0, "fare_amount") == 10.0

    captured = capsys.readouterr().out
    assert "01_ingest_bronze" in captured
    assert "Completed step" in captured


def test_write_delta_table_creates_schema_and_writes_delta():
    mock_spark = MagicMock()
    mock_df = MagicMock()
    mock_writer = mock_df.write.format.return_value.mode.return_value
    mock_writer.option.return_value = mock_writer

    ctx = create_task_context(
        job_name="nyc_taxi_pipeline_job",
        task_name="02_transform_silver",
        environment="dev",
        catalog="workspace",
        init_spark=False,
    )
    # Attach mocked SparkSession via object.__setattr__ on frozen TaskContext
    object.__setattr__(ctx, "spark", mock_spark)

    write_delta_table(
        ctx,
        mock_df,
        "workspace.silver_dev.nyc_taxi_trips",
        mode="overwrite",
        replace_where="pickup_date >= '2016-01-01'",
    )

    mock_spark.sql.assert_called_once_with("CREATE SCHEMA IF NOT EXISTS `workspace`.`silver_dev`")
    mock_writer.option.assert_called_once_with("replaceWhere", "pickup_date >= '2016-01-01'")
    mock_writer.saveAsTable.assert_called_once_with("workspace.silver_dev.nyc_taxi_trips")

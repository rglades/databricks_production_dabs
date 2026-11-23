"""Unit tests for batch/nyc_taxi DAB configuration and common/dab_common modules."""

import sys
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(REPO_ROOT / "common"))

from dab_common.logging import JobLogger
from dab_common.orchestration import build_audit_metadata, create_task_context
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
    assert "dev" in config["targets"]
    assert "prod" in config["targets"]
    assert config["targets"]["dev"]["workspace"]["host"] == "https://dbc-feeaafba-d526.cloud.databricks.com/"
    assert config["targets"]["dev"]["variables"]["bronze_schema"] == "dev_bronze"
    assert config["targets"]["prod"]["variables"]["bronze_schema"] == "bronze"


def test_numbered_job_tasks_and_environment_config():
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

    env_spec = job["environments"][0]["spec"]
    assert "--find-links /Volumes/workspace/default/common/pypi" in env_spec["dependencies"]
    assert "pydantic==2.8.2" in env_spec["dependencies"]


def test_common_orchestration_and_logging(capsys):
    ctx = create_task_context(
        job_name="nyc_taxi_pipeline_job",
        task_name="01_ingest_bronze",
        environment="dev",
        catalog="workspace",
        init_spark=False,
    )
    assert isinstance(ctx.logger, JobLogger)
    ctx.logger.banner("Unit Test Banner", {"Table": "workspace.dev_bronze.nyc_taxi_trips"})
    with ctx.logger.step("Validate required columns"):
        validate_required_columns(
            ["tpep_pickup_datetime", "tpep_dropoff_datetime", "trip_distance", "fare_amount", "pickup_zip"],
            ["trip_distance", "fare_amount", "pickup_zip"],
        )
    meta = build_audit_metadata("dev", "nyc_taxi", "samples.nyctaxi.trips")
    assert meta["_bundle_env"] == "dev"
    assert assert_positive_threshold(10.0, "fare_amount") == 10.0

    captured = capsys.readouterr().out
    assert "01_ingest_bronze" in captured
    assert "Completed step" in captured

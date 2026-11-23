"""Unit tests for nyc_taxi_analytics DAB configuration and common orchestration/logging/testing modules."""

from pathlib import Path
import sys
import yaml

REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO_ROOT))

from common.logging import JobLogger
from common.orchestration import build_audit_metadata, create_task_context
from common.testing import (
    assert_positive_threshold,
    assert_valid_dab_job_tasks,
    validate_required_columns,
)


def test_databricks_bundle_yaml_structure():
    bundle_file = REPO_ROOT / "dabs" / "nyc_taxi_analytics" / "databricks.yml"
    assert bundle_file.exists()
    config = yaml.safe_load(bundle_file.read_text())

    assert config["bundle"]["name"] == "nyc_taxi_analytics"
    assert "dev" in config["targets"]
    assert "prod" in config["targets"]
    assert config["targets"]["dev"]["workspace"]["host"] == "https://dbc-feeaafba-d526.cloud.databricks.com/"


def test_numbered_job_tasks_and_pypi_config():
    job_file = REPO_ROOT / "dabs" / "nyc_taxi_analytics" / "resources" / "nyc_taxi_job.yml"
    assert job_file.exists()
    job_cfg = yaml.safe_load(job_file.read_text())

    job = job_cfg["resources"]["jobs"]["nyc_taxi_pipeline_job"]
    expected_tasks = [
        "01_ingest_bronze",
        "02_transform_silver",
        "03_aggregate_gold",
    ]
    assert_valid_dab_job_tasks(job, expected_tasks)

    python_files = [t["spark_python_task"]["python_file"] for t in job["tasks"]]
    assert python_files == [
        "../src/01_ingest_bronze.py",
        "../src/02_transform_silver.py",
        "../src/03_aggregate_gold.py",
    ]

    cluster = job["job_clusters"][0]["new_cluster"]
    assert "PYPI" in cluster["spark_env_vars"]
    init_destinations = [s["volumes"]["destination"] for s in cluster["init_scripts"]]
    assert init_destinations == ["/Volumes/workspace/default/common/init_scripts/init_pypi.sh"]


def test_common_orchestration_and_logging(capsys):
    ctx = create_task_context(
        job_name="nyc_taxi_pipeline_job",
        task_name="01_ingest_bronze",
        environment="dev",
        catalog="workspace",
        init_spark=False,
    )
    assert isinstance(ctx.logger, JobLogger)
    ctx.logger.banner("Unit Test Banner", {"Table": "workspace.bronze.nyc_taxi_trips"})
    with ctx.logger.step("Validate required columns"):
        validate_required_columns(
            ["tpep_pickup_datetime", "tpep_dropoff_datetime", "trip_distance", "fare_amount", "pickup_zip"],
            ["trip_distance", "fare_amount", "pickup_zip"],
        )
    meta = build_audit_metadata("dev", "nyc_taxi_analytics", "samples.nyctaxi.trips")
    assert meta["_bundle_env"] == "dev"
    assert assert_positive_threshold(10.0, "fare_amount") == 10.0

    captured = capsys.readouterr().out
    assert "01_ingest_bronze" in captured
    assert "Completed step" in captured

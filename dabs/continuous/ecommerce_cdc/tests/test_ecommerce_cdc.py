"""Unit tests for continuous/ecommerce_cdc DAB configuration, CDC event generator, and pipeline contracts."""

import ast
import json
import sys
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[4]
BUNDLE_ROOT = REPO_ROOT / "dabs" / "continuous" / "ecommerce_cdc"
SRC_DIR = BUNDLE_ROOT / "src"

sys.path.insert(0, str(REPO_ROOT / "common"))
sys.path.insert(0, str(SRC_DIR))

from cdc_events import (
    REQUIRED_CDC_COLUMNS,
    generate_cdc_batch,
    serialize_events_ndjson,
    validate_cdc_events,
)
from dab_common.testing import assert_valid_dab_job_tasks


def test_databricks_bundle_yaml_structure():
    bundle_file = BUNDLE_ROOT / "databricks.yml"
    assert bundle_file.exists()
    config = yaml.safe_load(bundle_file.read_text())

    assert config["bundle"]["name"] == "ecommerce_cdc"
    for var_name in (
        "catalog",
        "pipeline_schema",
        "landing_volume_dir",
        "pipeline_continuous",
        "continuous_job_pause_status",
    ):
        assert var_name in config["variables"]

    dev = config["targets"]["dev"]
    assert dev["workspace"]["host"] == "https://dbc-feeaafba-d526.cloud.databricks.com/"
    assert dev["variables"]["pipeline_schema"] == "ecommerce_cdc_dev"
    assert dev["variables"]["pipeline_continuous"] is False
    assert dev["variables"]["continuous_job_pause_status"] == "PAUSED"

    prod = config["targets"]["prod"]
    assert prod["variables"]["pipeline_schema"] == "ecommerce_cdc"
    assert prod["variables"]["pipeline_continuous"] is True
    assert prod["variables"]["continuous_job_pause_status"] == "UNPAUSED"


def test_pipeline_resource_yaml_structure():
    pipeline_file = BUNDLE_ROOT / "resources" / "ecommerce_cdc_pipeline.yml"
    assert pipeline_file.exists()
    cfg = yaml.safe_load(pipeline_file.read_text())

    pipeline = cfg["resources"]["pipelines"]["ecommerce_cdc_pipeline"]
    assert pipeline["serverless"] is True
    assert pipeline["catalog"] == "${var.catalog}"
    assert pipeline["schema"] == "${var.pipeline_schema}"
    assert pipeline["channel"] == "CURRENT"

    library_paths = [lib["notebook"]["path"] for lib in pipeline["libraries"]]
    assert library_paths == [
        "../src/01_bronze_cdc_events.py",
        "../src/02_silver_orders_scd2.py",
        "../src/03_gold_order_kpis.py",
    ]
    for rel_path in library_paths:
        resolved = (pipeline_file.parent / rel_path).resolve()
        assert resolved.exists(), f"Missing pipeline library: {resolved}"


def test_jobs_resource_yaml_structure():
    jobs_file = BUNDLE_ROOT / "resources" / "ecommerce_cdc_jobs.yml"
    assert jobs_file.exists()
    cfg = yaml.safe_load(jobs_file.read_text())
    jobs = cfg["resources"]["jobs"]

    gen_job = jobs["ecommerce_cdc_generator_job"]
    assert gen_job["max_concurrent_runs"] == 1
    assert gen_job["timeout_seconds"] == 1800
    assert_valid_dab_job_tasks(gen_job, ["00_generate_cdc_events"])
    gen_task = gen_job["tasks"][0]
    assert gen_task["max_retries"] == 2
    assert gen_task["min_retry_interval_millis"] == 30000
    assert gen_task["notebook_task"]["notebook_path"] == "../src/00_generate_cdc_events.py"
    assert gen_job["environments"][0]["spec"]["environment_version"] == "4"

    cont_job = jobs["ecommerce_cdc_continuous_job"]
    assert cont_job["max_concurrent_runs"] == 1
    assert cont_job["continuous"]["pause_status"] == "${var.continuous_job_pause_status}"
    assert_valid_dab_job_tasks(cont_job, ["01_run_cdc_pipeline"])
    assert cont_job["tasks"][0]["pipeline_task"]["pipeline_id"] == "${resources.pipelines.ecommerce_cdc_pipeline.id}"


@pytest.mark.parametrize(
    ("scenario", "expected_count"),
    [
        ("initial_load", 5),
        ("updates_and_deletes", 5),
        ("out_of_order_late_events", 2),
        ("full_demo", 12),
    ],
)
def test_cdc_event_scenarios_and_ndjson_roundtrip(scenario: str, expected_count: int):
    events = generate_cdc_batch(scenario)
    assert len(events) == expected_count
    validate_cdc_events(events)

    ndjson = serialize_events_ndjson(events)
    parsed = [json.loads(line) for line in ndjson.strip().splitlines()]
    assert len(parsed) == expected_count
    for row in parsed:
        for col in REQUIRED_CDC_COLUMNS:
            assert col in row


def test_out_of_order_scenario_has_regressive_sequence_for_ord_1001():
    updates = generate_cdc_batch("updates_and_deletes")
    late = generate_cdc_batch("out_of_order_late_events")

    ord_1001_update_seq = next(e["sequence_num"] for e in updates if e["order_id"] == "ORD-1001")
    ord_1001_late_seq = next(e["sequence_num"] for e in late if e["order_id"] == "ORD-1001")
    assert ord_1001_late_seq < ord_1001_update_seq


def test_cdc_validation_rejects_invalid_inputs():
    with pytest.raises(ValueError, match="Unsupported batch_scenario"):
        generate_cdc_batch("unknown_scenario")

    with pytest.raises(ValueError, match="cannot be empty"):
        validate_cdc_events([])

    bad_op = generate_cdc_batch("out_of_order_late_events")
    bad_op[0]["op"] = "UPSERT"
    with pytest.raises(ValueError, match="invalid op"):
        validate_cdc_events(bad_op)

    bad_seq = generate_cdc_batch("out_of_order_late_events")
    bad_seq[0]["sequence_num"] = 0
    with pytest.raises(ValueError, match="invalid sequence_num"):
        validate_cdc_events(bad_seq)


def test_pipeline_notebooks_parse_as_valid_python_and_declare_expected_tables():
    bronze_src = (SRC_DIR / "01_bronze_cdc_events.py").read_text()
    silver_src = (SRC_DIR / "02_silver_orders_scd2.py").read_text()
    gold_src = (SRC_DIR / "03_gold_order_kpis.py").read_text()

    for source in (bronze_src, silver_src, gold_src):
        ast.parse(source)

    assert "bronze_ecommerce_cdc_events" in bronze_src
    assert "cloudFiles" in bronze_src
    assert "silver_ecommerce_orders_scd2" in silver_src
    assert "create_auto_cdc_flow" in silver_src
    assert "stored_as_scd_type=2" in silver_src
    assert "gold_orders_current_state" in gold_src
    assert "gold_order_kpis_by_region" in gold_src
    assert "gold_order_cdc_audit_summary" in gold_src

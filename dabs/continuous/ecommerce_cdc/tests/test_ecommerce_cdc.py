"""Unit tests for continuous/ecommerce_cdc DAB configuration, CDC event generator, and foreachBatch contracts."""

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
        "bronze_schema",
        "silver_schema",
        "gold_schema",
        "landing_volume_dir",
        "checkpoint_base_dir",
        "continuous_job_pause_status",
    ):
        assert var_name in config["variables"]

    dev = config["targets"]["dev"]
    assert dev["workspace"]["host"] == "https://dbc-feeaafba-d526.cloud.databricks.com/"
    assert dev["variables"]["bronze_schema"] == "bronze_dev"
    assert dev["variables"]["silver_schema"] == "silver_dev"
    assert dev["variables"]["gold_schema"] == "gold_dev"
    assert dev["variables"]["continuous_job_pause_status"] == "PAUSED"

    prod = config["targets"]["prod"]
    assert prod["variables"]["bronze_schema"] == "bronze"
    assert prod["variables"]["silver_schema"] == "silver"
    assert prod["variables"]["gold_schema"] == "gold"
    assert prod["variables"]["continuous_job_pause_status"] == "UNPAUSED"


def test_no_lakeflow_pipeline_resource_present():
    assert not (BUNDLE_ROOT / "resources" / "ecommerce_cdc_pipeline.yml").exists()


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
    assert_valid_dab_job_tasks(
        cont_job,
        ["01_ingest_bronze_stream", "02_merge_silver_scd2", "03_aggregate_gold_kpis"],
    )
    notebook_paths = [t["notebook_task"]["notebook_path"] for t in cont_job["tasks"]]
    assert notebook_paths == [
        "../src/01_bronze_cdc_events.py",
        "../src/02_silver_orders_scd2.py",
        "../src/03_gold_order_kpis.py",
    ]
    for rel_path in notebook_paths:
        assert (jobs_file.parent / rel_path).resolve().exists()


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


def test_pipeline_notebooks_parse_as_valid_python_and_use_foreach_batch_merge():
    bronze_src = (SRC_DIR / "01_bronze_cdc_events.py").read_text()
    silver_src = (SRC_DIR / "02_silver_orders_scd2.py").read_text()
    gold_src = (SRC_DIR / "03_gold_order_kpis.py").read_text()

    for source in (bronze_src, silver_src, gold_src):
        ast.parse(source)

    assert "cloudFiles" in bronze_src
    assert "availableNow=True" in bronze_src
    assert "ecommerce_cdc_events" in bronze_src

    assert "foreachBatch" in silver_src
    assert "MERGE INTO" in silver_src
    assert "delta.enableChangeDataFeed" in silver_src
    assert "availableNow=True" in silver_src
    assert "ecommerce_orders_scd2" in silver_src

    assert "ecommerce_orders_current_state" in gold_src
    assert "ecommerce_order_kpis_by_region" in gold_src
    assert "ecommerce_order_cdc_audit_summary" in gold_src

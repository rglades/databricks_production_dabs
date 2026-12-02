# Databricks notebook source
"""Task 00 — Generate deterministic E-Commerce Orders CDC JSON batches into a Unity Catalog Volume."""

from __future__ import annotations

import sys
from datetime import UTC, datetime
from pathlib import Path

# Import shared `dab_common` from Unity Catalog Volume (or local `common/` in unit tests)
_COMMON_VOLUME_ROOT = "/Volumes/workspace/default/common"
if Path(_COMMON_VOLUME_ROOT, "dab_common").is_dir() and _COMMON_VOLUME_ROOT not in sys.path:
    sys.path.insert(0, _COMMON_VOLUME_ROOT)

if "__file__" in globals():
    _SRC_DIR = str(Path(__file__).resolve().parent)
    if _SRC_DIR not in sys.path:
        sys.path.insert(0, _SRC_DIR)

from cdc_events import generate_cdc_batch, serialize_events_ndjson
from dab_common.orchestration import create_task_context


def write_cdc_batch_file(landing_volume_dir: str, scenario: str) -> Path:
    """Generate, validate, and write a timestamped NDJSON CDC batch file to landing_volume_dir."""
    events = generate_cdc_batch(scenario)
    ndjson_payload = serialize_events_ndjson(events)

    target_dir = Path(landing_volume_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    timestamp_tag = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    output_path = target_dir / f"batch_{scenario}_{timestamp_tag}.json"
    output_path.write_text(ndjson_payload, encoding="utf-8")
    return output_path


def main() -> None:
    dbutils.widgets.text("landing_volume_dir", "/Volumes/workspace/default/common/landing/ecommerce_cdc")
    dbutils.widgets.text("batch_scenario", "initial_load")
    dbutils.widgets.text("bundle_env", "dev")

    landing_volume_dir = dbutils.widgets.get("landing_volume_dir")
    batch_scenario = dbutils.widgets.get("batch_scenario")
    bundle_env = dbutils.widgets.get("bundle_env")

    ctx = create_task_context(
        job_name="ecommerce_cdc_generator_job",
        task_name="00_generate_cdc_events",
        environment=bundle_env,
        init_spark=False,
    )
    ctx.logger.banner(
        title="Generate E-Commerce Orders CDC Batch",
        metadata={
            "Scenario": batch_scenario,
            "Landing Volume Dir": landing_volume_dir,
        },
    )

    with ctx.logger.step(f"Write CDC batch for scenario '{batch_scenario}'"):
        output_path = write_cdc_batch_file(landing_volume_dir=landing_volume_dir, scenario=batch_scenario)

    ctx.logger.info(f"CDC batch written successfully: {output_path}")


if __name__ == "__main__":
    main()

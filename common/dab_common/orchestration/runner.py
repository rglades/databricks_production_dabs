"""Standardized Spark task orchestration, audit metadata, and Delta writer utilities."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from dab_common.logging.job_logger import JobLogger


def validate_required_columns(actual_columns: Iterable[str], required_columns: Sequence[str]) -> list[str]:
    """Verify all required_columns are present in actual_columns, raising ValueError if any are missing."""
    actual_set = set(actual_columns)
    missing = [col for col in required_columns if col not in actual_set]
    if missing:
        raise ValueError(f"DataFrame is missing required columns: {missing}")
    return []


@dataclass(frozen=True)
class TaskContext:
    """Holds runtime context for an orchestrated Databricks Spark ETL task."""

    job_name: str
    task_name: str
    environment: str
    catalog: str
    logger: JobLogger
    spark: Any = None


def build_audit_metadata(environment: str, bundle_name: str, source_table: str) -> dict[str, str]:
    """Build standard audit column values for Medallion Delta tables."""
    normalized_env = environment.lower()
    if normalized_env not in {"dev", "staging", "prod"}:
        raise ValueError(f"Unsupported environment '{environment}'. Must be one of: dev, staging, prod.")
    return {
        "_bundle_env": normalized_env,
        "_bundle_name": bundle_name,
        "_source_table": source_table,
        "_ingested_at_utc": datetime.now(timezone.utc).isoformat(),
    }


def create_task_context(
    job_name: str,
    task_name: str,
    environment: str = "dev",
    catalog: str = "workspace",
    init_spark: bool = True,
) -> TaskContext:
    """Initialize a TaskContext with a clean JobLogger and optional SparkSession."""
    logger = JobLogger(job_name=job_name, task_name=task_name, environment=environment)
    spark = None
    if init_spark:
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.appName(f"{job_name}__{task_name}").getOrCreate()
    return TaskContext(
        job_name=job_name,
        task_name=task_name,
        environment=environment,
        catalog=catalog,
        logger=logger,
        spark=spark,
    )


def write_delta_table(
    ctx: TaskContext,
    df: Any,
    target_table: str,
    mode: str = "overwrite",
    overwrite_schema: bool = False,
    replace_where: str | None = None,
) -> None:
    """Orchestrate a logged Delta Lake table write, ensuring the target schema exists."""
    parts = target_table.split(".")
    if len(parts) == 3 and ctx.spark is not None:
        catalog_name, schema_name, _ = parts
        ctx.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog_name}`.`{schema_name}`")

    with ctx.logger.step(f"Write Delta table -> {target_table} (mode={mode})"):
        writer = df.write.format("delta").mode(mode)
        if overwrite_schema:
            writer = writer.option("overwriteSchema", "true")
        if replace_where:
            writer = writer.option("replaceWhere", replace_where)
        writer.saveAsTable(target_table)

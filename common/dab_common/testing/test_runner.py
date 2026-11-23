"""Shared test helpers and schema validation utilities used across DAB test suites."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any


@dataclass
class MockDataFrame:
    """Lightweight mock DataFrame for unit-testing schema and metadata orchestration without a JVM."""

    columns: list[str]
    rows: list[dict[str, Any]] = field(default_factory=list)


def validate_required_columns(actual_columns: Iterable[str], required_columns: Sequence[str]) -> list[str]:
    """Verify all required_columns are present in actual_columns, raising ValueError if any are missing."""
    actual_set = set(actual_columns)
    missing = [col for col in required_columns if col not in actual_set]
    if missing:
        raise ValueError(f"DataFrame is missing required columns: {missing}")
    return []


def assert_positive_threshold(value: float, field_name: str = "metric") -> float:
    """Ensure a numeric threshold or configuration value is strictly positive."""
    if value <= 0:
        raise ValueError(f"Expected '{field_name}' to be > 0, got {value}")
    return float(value)


def assert_valid_dab_job_tasks(job_dict: dict[str, Any], expected_task_keys: Sequence[str]) -> None:
    """Validate that a DAB job definition contains the expected ordered task keys and python files."""
    tasks = job_dict.get("tasks", [])
    actual_keys = [task.get("task_key") for task in tasks]
    if actual_keys != list(expected_task_keys):
        raise AssertionError(f"Expected task keys {list(expected_task_keys)}, got {actual_keys}")
    for task in tasks:
        if "spark_python_task" not in task and "notebook_task" not in task:
            raise AssertionError(
                f"Task '{task.get('task_key')}' must define a 'spark_python_task' or 'notebook_task'"
            )

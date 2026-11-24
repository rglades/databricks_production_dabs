"""Structured, human-readable console logger for Databricks driver logs."""

from __future__ import annotations

import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any


class JobLogger:
    """Formats Databricks ETL task output with clean banners, timestamps, and step timings."""

    def __init__(self, job_name: str, task_name: str, environment: str = "dev") -> None:
        self.job_name = job_name
        self.task_name = task_name
        self.environment = environment

    @staticmethod
    def _utc_now() -> str:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    def _emit(self, level: str, message: str) -> None:
        line = f"[{self._utc_now()}] [{level:<5}] [{self.environment.upper()}] [{self.task_name}] {message}"
        print(line, file=sys.stdout, flush=True)

    def banner(self, title: str, metadata: dict[str, Any] | None = None) -> None:
        border = "=" * 80
        print(f"\n{border}", file=sys.stdout)
        print(f"  JOB : {self.job_name}", file=sys.stdout)
        print(f"  TASK: {self.task_name} — {title}", file=sys.stdout)
        print(f"  ENV : {self.environment.upper()} | TIME: {self._utc_now()}", file=sys.stdout)
        if metadata:
            print("-" * 80, file=sys.stdout)
            for key, value in metadata.items():
                print(f"  {key:<22}: {value}", file=sys.stdout)
        print(f"{border}\n", file=sys.stdout, flush=True)

    def info(self, message: str) -> None:
        self._emit("INFO", message)

    def warn(self, message: str) -> None:
        self._emit("WARN", message)

    def error(self, message: str) -> None:
        self._emit("ERROR", message)

    @contextmanager
    def step(self, step_name: str) -> Iterator[None]:
        """Log the start, duration, and completion status of an ETL step."""
        self.info(f"▶ Starting step: {step_name}")
        start_ts = time.perf_counter()
        try:
            yield
        except Exception as exc:
            elapsed = time.perf_counter() - start_ts
            self.error(f"✖ Step failed after {elapsed:.2f}s: {step_name} ({exc})")
            raise
        else:
            elapsed = time.perf_counter() - start_ts
            self.info(f"✔ Completed step in {elapsed:.2f}s: {step_name}")

"""Pytest fixtures."""

from __future__ import annotations

import shutil
from collections.abc import Iterator

import pytest

from streaming.config import reset_settings


@pytest.fixture(autouse=True)
def _reset_settings() -> Iterator[None]:
    reset_settings()
    yield
    reset_settings()


@pytest.fixture(scope="session")
def spark() -> Iterator:
    """A local SparkSession. Skipped automatically if Spark/JRE unavailable."""
    if shutil.which("java") is None:
        pytest.skip("Java not available — Spark tests skipped (CI installs JDK 17)")

    try:
        from pyspark.sql import SparkSession

        session = (
            SparkSession.builder.master("local[2]")
            .appName("streaming-tests")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate()
        )
        session.sparkContext.setLogLevel("ERROR")
    except Exception as exc:
        pytest.skip(f"could not start a local Spark session: {exc}")
    yield session
    session.stop()

"""Shared fixtures for pipeline unit and PySpark integration tests."""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from src.common.config import Settings


@pytest.fixture(scope="session")
def spark() -> Iterator[Any]:
    """Session-scoped local SparkSession (ANSI mode, UTC), skipped without PySpark/HADOOP_HOME."""
    pytest.importorskip("pyspark")
    if sys.platform == "win32" and not os.environ.get("HADOOP_HOME"):
        pytest.skip(
            "PySpark Parquet/streaming tests require HADOOP_HOME on Windows. "
            "Run via: docker compose --env-file .env -f docker/docker-compose.yml "
            "run --rm --entrypoint pytest pyspark-etl -v"
        )

    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.appName("test-olist-pipeline")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()


@pytest.fixture
def make_settings(tmp_path: Path) -> Callable[..., Settings]:
    """Factory fixture returning a local test Settings object rooted at tmp_path."""

    def _make(
        *,
        app_name: str = "test-olist-pipeline",
        dataset_version: str = "test_v1",
    ) -> Settings:
        return Settings(
            minio_endpoint="http://localhost:9000",
            minio_user="test_user",
            minio_password="test_password",
            minio_bucket="olist-lake",
            postgres_host="localhost",
            postgres_port=5432,
            postgres_db="olist_analytics",
            postgres_user="test_user",
            postgres_password="test_password",
            postgres_agent_user="agent_reader",
            postgres_agent_password="",
            spark_master="local[2]",
            spark_app_name=app_name,
            spark_driver_memory="1g",
            spark_packages="",
            spark_s3a_magic_committer=False,
            raw_data_dir=tmp_path / "raw",
            lake_dir=tmp_path / "lake",
            sample_data_dir=tmp_path / "sample",
            migrations_dir=tmp_path / "migrations",
            dataset_version=dataset_version,
            as_of_date="2018-08-31",
        )

    return _make

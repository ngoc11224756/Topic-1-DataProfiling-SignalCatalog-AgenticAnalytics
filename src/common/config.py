"""Centralized environment & path configuration for the Olist Lakehouse pipeline.

All sensitive credentials (PostgreSQL, MinIO) must be provided via `.env` or OS
environment variables — no passwords are hardcoded in source code.
"""

from __future__ import annotations

import argparse
import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

DEFAULT_SPARK_SHUFFLE_PARTITIONS = 8

DEFAULT_SPARK_PACKAGES = (
    "org.postgresql:postgresql:42.7.4,"
    "org.apache.hadoop:hadoop-aws:3.4.1,"
    "org.apache.spark:spark-hadoop-cloud_2.13:4.0.0"
)


def _require_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(
            f"Missing required environment variable '{name}'. "
            "Copy `.env.example` to `.env` and fill in your credentials."
        )
    return value


def _parse_positive_int_env(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        parsed = int(raw)
    except ValueError as exc:
        raise ValueError(f"Invalid {name}={raw!r}: expected a positive integer (>= 1).") from exc
    if parsed < 1:
        raise ValueError(f"Invalid {name}={raw!r}: expected a positive integer (>= 1).")
    return parsed


def positive_int(value: str) -> int:
    """Argparse type validator for strictly positive integers (>= 1)."""
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Expected a positive integer, got {value!r}") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError(f"Expected a positive integer (>= 1), got {parsed}")
    return parsed


@dataclass(frozen=True)
class Settings:
    # MinIO / S3 Object Storage (Bronze / Silver / Gold Parquet Lake)
    minio_endpoint: str
    minio_user: str
    minio_password: str
    minio_bucket: str

    # PostgreSQL Serving DB (Gold + DQ only)
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str
    postgres_agent_user: str
    postgres_agent_password: str

    # PySpark
    spark_master: str
    spark_app_name: str
    spark_driver_memory: str
    spark_packages: str
    spark_s3a_magic_committer: bool

    # Local paths & versioning
    raw_data_dir: Path
    lake_dir: Path
    sample_data_dir: Path
    migrations_dir: Path
    dataset_version: str
    as_of_date: str
    spark_shuffle_partitions: int = DEFAULT_SPARK_SHUFFLE_PARTITIONS

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"

    @property
    def psycopg_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} "
            f"dbname={self.postgres_db} user={self.postgres_user} "
            f"password={self.postgres_password}"
        )

    def lake_uri(
        self,
        layer: str,
        table: str,
        dataset_version: str | None = None,
    ) -> str:
        ver = dataset_version or self.dataset_version
        return f"s3a://{self.minio_bucket}/{layer}/{ver}/{table}"


def get_settings() -> Settings:
    spark_packages = os.getenv("SPARK_PACKAGES", DEFAULT_SPARK_PACKAGES).strip()
    magic_env = os.getenv("SPARK_S3A_MAGIC_COMMITTER", "").strip().lower()
    if magic_env in {"1", "true", "yes"}:
        spark_s3a_magic_committer = True
    elif magic_env in {"0", "false", "no"}:
        spark_s3a_magic_committer = False
    else:
        spark_s3a_magic_committer = "spark-hadoop-cloud" in spark_packages

    return Settings(
        minio_endpoint=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
        minio_user=_require_env("MINIO_ROOT_USER"),
        minio_password=_require_env("MINIO_ROOT_PASSWORD"),
        minio_bucket=os.getenv("MINIO_BUCKET", "olist-lake"),
        postgres_host=os.getenv("POSTGRES_HOST", "localhost"),
        postgres_port=int(os.getenv("POSTGRES_PORT", "5432")),
        postgres_db=os.getenv("POSTGRES_DB", "olist_analytics"),
        postgres_user=_require_env("POSTGRES_USER"),
        postgres_password=_require_env("POSTGRES_PASSWORD"),
        postgres_agent_user=os.getenv("POSTGRES_AGENT_USER", "agent_reader"),
        postgres_agent_password=os.getenv("POSTGRES_AGENT_PASSWORD", "").strip(),
        spark_master=os.getenv("SPARK_MASTER", "local[*]"),
        spark_app_name=os.getenv("SPARK_APP_NAME", "olist-analytics-pipeline"),
        spark_driver_memory=os.getenv("SPARK_DRIVER_MEMORY", "4g"),
        spark_packages=spark_packages,
        spark_s3a_magic_committer=spark_s3a_magic_committer,
        raw_data_dir=PROJECT_ROOT / os.getenv("RAW_DATA_DIR", "data/raw"),
        lake_dir=PROJECT_ROOT / os.getenv("LAKE_DIR", "data/lake"),
        sample_data_dir=PROJECT_ROOT / os.getenv("SAMPLE_DATA_DIR", "sample_data"),
        migrations_dir=PROJECT_ROOT / "migrations",
        dataset_version=os.getenv("DATASET_VERSION", "kaggle_v1"),
        as_of_date=os.getenv("AS_OF_DATE", "2018-08-31"),
        spark_shuffle_partitions=_parse_positive_int_env(
            "SPARK_SHUFFLE_PARTITIONS", DEFAULT_SPARK_SHUFFLE_PARTITIONS
        ),
    )

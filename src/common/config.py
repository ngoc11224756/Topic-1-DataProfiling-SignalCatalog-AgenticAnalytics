"""Centralized environment & path configuration for the Olist Lakehouse pipeline.

All sensitive credentials (PostgreSQL, MinIO) must be provided via `.env` or OS
environment variables — no passwords are hardcoded in source code.
"""

from __future__ import annotations

import argparse
import os
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

DEFAULT_SPARK_SHUFFLE_PARTITIONS = 8
SERVING_DATASET_VERSION = "kaggle_v1"

DEFAULT_SPARK_PACKAGES = (
    "org.postgresql:postgresql:42.7.4,"
    "org.apache.hadoop:hadoop-aws:3.4.1,"
    "org.apache.spark:spark-hadoop-cloud_2.13:4.0.0"
)

VALID_POSTGRES_SSLMODES = frozenset(
    {"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}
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


def _parse_postgres_sslmode(raw: str) -> str:
    mode = raw.strip().lower()
    if not mode:
        return ""
    if mode not in VALID_POSTGRES_SSLMODES:
        allowed = ", ".join(sorted(VALID_POSTGRES_SSLMODES))
        raise ValueError(f"Invalid POSTGRES_SSLMODE={raw!r}: expected one of {allowed}.")
    return mode


def positive_int(value: str) -> int:
    """Argparse type validator for strictly positive integers (>= 1)."""
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Expected a positive integer, got {value!r}") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError(f"Expected a positive integer (>= 1), got {parsed}")
    return parsed


def ensure_serving_version(dataset_version: str) -> None:
    """Block non-serving datasets from overwriting PostgreSQL `gold.*` serving tables."""
    if dataset_version != SERVING_DATASET_VERSION:
        raise ValueError(
            f"PostgreSQL gold.* only serves dataset_version={SERVING_DATASET_VERSION!r}, "
            f"got {dataset_version!r}. Add --skip-pg-load to write Parquet only."
        )


def _quote_libpq_value(value: str) -> str:
    """Quote a libpq conninfo value when empty or containing whitespace, `'`, or `\\`."""
    if value == "" or any(ch.isspace() or ch in {"'", "\\"} for ch in value):
        escaped = value.replace("\\", "\\\\").replace("'", "\\'")
        return f"'{escaped}'"
    return value


def validate_required_columns(
    columns: Sequence[str],
    table_name: str,
    required_columns: Sequence[str],
    *,
    check_duplicates: bool = False,
    context: str = "Pipeline",
) -> None:
    """Validate that required columns exist (and optionally contain no duplicates)."""
    if check_duplicates:
        seen: set[str] = set()
        duplicates: list[str] = []
        for col in columns:
            if col in seen and col not in duplicates:
                duplicates.append(col)
            seen.add(col)
        if duplicates:
            raise ValueError(
                f"[{context}] Schema contract violation for table '{table_name}': "
                f"duplicate column(s): {duplicates}."
            )
    present = set(columns)
    missing = [col for col in required_columns if col not in present]
    if missing:
        raise ValueError(
            f"[{context}] Schema contract violation for table '{table_name}': "
            f"missing required column(s): {missing}. Present columns: {list(columns)}"
        )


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
    postgres_sslmode: str = ""

    @property
    def jdbc_url(self) -> str:
        base = f"jdbc:postgresql://{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        if self.postgres_sslmode:
            return f"{base}?{urlencode({'sslmode': self.postgres_sslmode})}"
        return base

    @property
    def psycopg_dsn(self) -> str:
        dsn = (
            f"host={_quote_libpq_value(self.postgres_host)} port={self.postgres_port} "
            f"dbname={_quote_libpq_value(self.postgres_db)} "
            f"user={_quote_libpq_value(self.postgres_user)} "
            f"password={_quote_libpq_value(self.postgres_password)}"
        )
        if self.postgres_sslmode:
            dsn = f"{dsn} sslmode={self.postgres_sslmode}"
        return dsn

    def psycopg_connect_kwargs(
        self,
        *,
        user: str | None = None,
        password: str | None = None,
        connect_timeout: int | None = None,
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "host": self.postgres_host,
            "port": self.postgres_port,
            "dbname": self.postgres_db,
            "user": self.postgres_user if user is None else user,
            "password": self.postgres_password if password is None else password,
        }
        if connect_timeout is not None:
            kwargs["connect_timeout"] = connect_timeout
        if self.postgres_sslmode:
            kwargs["sslmode"] = self.postgres_sslmode
        return kwargs

    def layer_root(
        self,
        layer: str,
        dataset_version: str | None = None,
        base_uri: str | None = None,
    ) -> str:
        if base_uri:
            return base_uri.rstrip("/")
        ver = dataset_version or self.dataset_version
        return f"s3a://{self.minio_bucket}/{layer}/{ver}"

    def lake_uri(
        self,
        layer: str,
        table: str,
        dataset_version: str | None = None,
        base_uri: str | None = None,
    ) -> str:
        root = self.layer_root(layer, dataset_version=dataset_version, base_uri=base_uri)
        return f"{root}/{table}"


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
        postgres_sslmode=_parse_postgres_sslmode(os.getenv("POSTGRES_SSLMODE", "")),
    )

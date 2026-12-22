"""Centralized environment & path configuration for the Olist pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")


@dataclass(frozen=True)
class Settings:
    postgres_host: str = os.getenv("POSTGRES_HOST", "localhost")
    postgres_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    postgres_db: str = os.getenv("POSTGRES_DB", "olist_analytics")
    postgres_user: str = os.getenv("POSTGRES_USER", "olist_admin")
    postgres_password: str = os.getenv("POSTGRES_PASSWORD", "olist_dev_password")
    database_url: str = os.getenv("DATABASE_URL", "")

    spark_master: str = os.getenv("SPARK_MASTER", "local[*]")
    spark_app_name: str = os.getenv("SPARK_APP_NAME", "olist-analytics-pipeline")
    spark_driver_memory: str = os.getenv("SPARK_DRIVER_MEMORY", "4g")
    spark_jars_local: str = os.getenv("SPARK_JARS_LOCAL", "")
    postgres_jdbc_package: str = os.getenv(
        "POSTGRES_JDBC_PACKAGE", "org.postgresql:postgresql:42.7.4"
    )

    raw_data_dir: Path = PROJECT_ROOT / os.getenv("RAW_DATA_DIR", "data/raw")
    lake_dir: Path = PROJECT_ROOT / os.getenv("LAKE_DIR", "data/lake")
    sample_data_dir: Path = PROJECT_ROOT / os.getenv("SAMPLE_DATA_DIR", "sample_data")
    migrations_dir: Path = PROJECT_ROOT / "migrations"

    dataset_version: str = os.getenv("DATASET_VERSION", "kaggle_v1")
    as_of_date: str = os.getenv("AS_OF_DATE", "2018-08-31")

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


def get_settings() -> Settings:
    return Settings()

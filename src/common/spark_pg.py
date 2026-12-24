"""PySpark session factory (MinIO S3A + PostgreSQL JDBC) and read/write helpers."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

from src.common.config import Settings, get_settings

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def build_spark_configs(settings: Settings) -> dict[str, str]:
    """Build Spark and S3A configuration options from pipeline settings."""
    use_ssl = settings.minio_endpoint.startswith("https://")
    configs: dict[str, str] = {
        "spark.driver.memory": settings.spark_driver_memory,
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": str(settings.spark_shuffle_partitions),
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.ui.showConsoleProgress": "false",
        # MinIO / S3A configuration
        "spark.hadoop.fs.s3a.endpoint": settings.minio_endpoint,
        "spark.hadoop.fs.s3a.access.key": settings.minio_user,
        "spark.hadoop.fs.s3a.secret.key": settings.minio_password,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str(use_ssl).lower(),
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.aws.credentials.provider": (
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        ),
        "spark.hadoop.fs.s3a.fast.upload": "true",
        "spark.hadoop.fs.s3a.connection.maximum": "64",
    }
    if settings.spark_packages:
        configs["spark.jars.packages"] = settings.spark_packages
    if settings.spark_s3a_magic_committer:
        configs.update(
            {
                "spark.hadoop.fs.s3a.committer.name": "magic",
                "spark.hadoop.fs.s3a.committer.magic.enabled": "true",
                "spark.hadoop.mapreduce.outputcommitter.factory.scheme.s3a": (
                    "org.apache.hadoop.fs.s3a.commit.S3ACommitterFactory"
                ),
                "spark.sql.sources.commitProtocolClass": (
                    "org.apache.spark.internal.io.cloud.PathOutputCommitProtocol"
                ),
                "spark.sql.parquet.output.committer.class": (
                    "org.apache.spark.internal.io.cloud.BindingParquetOutputCommitter"
                ),
            }
        )
    return configs


def get_spark(
    app_name: str | None = None,
    settings: Settings | None = None,
) -> SparkSession:
    from pyspark.sql import SparkSession

    cfg = settings or get_settings()
    builder = SparkSession.builder.appName(app_name or cfg.spark_app_name).master(cfg.spark_master)
    for key, value in build_spark_configs(cfg).items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark_log_level = os.getenv("SPARK_LOG_LEVEL", "ERROR").strip().upper()
    spark.sparkContext.setLogLevel(spark_log_level)
    return spark


def jdbc_properties(settings: Settings | None = None) -> dict[str, str]:
    cfg = settings or get_settings()
    return {
        "user": cfg.postgres_user,
        "password": cfg.postgres_password,
        "driver": "org.postgresql.Driver",
        "batchsize": "10000",
        "reWriteBatchedInserts": "true",
        "fetchsize": "10000",
    }


def read_pg(
    spark: SparkSession,
    table: str,
    settings: Settings | None = None,
    fetchsize: int | None = None,
) -> DataFrame:
    cfg = settings or get_settings()
    props = jdbc_properties(cfg)
    if fetchsize is not None:
        props["fetchsize"] = str(fetchsize)
    return spark.read.jdbc(
        url=cfg.jdbc_url,
        table=table,
        properties=props,
    )


def write_pg(
    df: DataFrame,
    table: str,
    mode: str = "overwrite",
    truncate: bool = True,
    partitions: int = 4,
    settings: Settings | None = None,
) -> None:
    """Write a Spark DataFrame to PostgreSQL while preserving yoyo table DDL/grants."""
    cfg = settings or get_settings()
    writer = (
        df.coalesce(partitions)
        .write.format("jdbc")
        .option("url", cfg.jdbc_url)
        .option("dbtable", table)
        .options(**jdbc_properties(cfg))
        .mode(mode)
    )
    if mode == "overwrite" and truncate:
        writer = writer.option("truncate", "true")
    writer.save()

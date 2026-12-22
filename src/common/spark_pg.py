"""PySpark session factory and PostgreSQL JDBC read/write helpers."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.common.config import Settings, get_settings


def get_spark(
    app_name: str | None = None,
    settings: Settings | None = None,
) -> SparkSession:
    cfg = settings or get_settings()
    builder = (
        SparkSession.builder.appName(app_name or cfg.spark_app_name)
        .master(cfg.spark_master)
        .config("spark.driver.memory", cfg.spark_driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
    )

    if cfg.spark_jars_local and Path(cfg.spark_jars_local).exists():
        builder = builder.config("spark.jars", cfg.spark_jars_local)
    else:
        builder = builder.config("spark.jars.packages", cfg.postgres_jdbc_package)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def jdbc_properties(settings: Settings | None = None) -> dict[str, str]:
    cfg = settings or get_settings()
    return {
        "user": cfg.postgres_user,
        "password": cfg.postgres_password,
        "driver": "org.postgresql.Driver",
        "batchsize": "10000",
    }


def read_pg(
    spark: SparkSession,
    table: str,
    settings: Settings | None = None,
) -> DataFrame:
    cfg = settings or get_settings()
    return spark.read.jdbc(
        url=cfg.jdbc_url,
        table=table,
        properties=jdbc_properties(cfg),
    )


def write_pg(
    df: DataFrame,
    table: str,
    mode: str = "overwrite",
    truncate: bool = True,
    partitions: int = 4,
    settings: Settings | None = None,
) -> None:
    """Write a Spark DataFrame to PostgreSQL while preserving table DDL/grants."""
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

"""PySpark session factory (MinIO S3A + PostgreSQL JDBC) and read/write helpers."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from src.common.config import Settings, get_settings


def get_spark(
    app_name: str | None = None,
    settings: Settings | None = None,
) -> SparkSession:
    cfg = settings or get_settings()
    use_ssl = cfg.minio_endpoint.startswith("https://")

    spark = (
        SparkSession.builder.appName(app_name or cfg.spark_app_name)
        .master(cfg.spark_master)
        .config("spark.driver.memory", cfg.spark_driver_memory)
        .config("spark.jars.packages", cfg.spark_packages)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        # MinIO / S3A configuration
        .config("spark.hadoop.fs.s3a.endpoint", cfg.minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", cfg.minio_user)
        .config("spark.hadoop.fs.s3a.secret.key", cfg.minio_password)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(use_ssl).lower())
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )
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

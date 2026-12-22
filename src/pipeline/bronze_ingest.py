"""Bronze layer ingestion: Raw CSVs -> MinIO S3A Parquet (all-string + lineage).

All business columns are intentionally kept as raw StringType (`chuỗi thô, giữ nguyên`)
so corrupted dates/numbers in injected-bug datasets are preserved for M1 EDA & M3 DQ
rather than silently cast to NULL during ingestion.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.common.config import Settings, get_settings

RAW_TABLES: dict[str, str] = {
    "orders": "olist_orders_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "product_category_name_translation": "product_category_name_translation.csv",
}


def _add_lineage(df: DataFrame, source_file: str, dataset_version: str) -> DataFrame:
    return (
        df.withColumn("_source_file", F.lit(source_file))
        .withColumn("_dataset_version", F.lit(dataset_version))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def run_bronze_batch(
    spark: SparkSession,
    input_dir: Path | None = None,
    dataset_version: str | None = None,
    settings: Settings | None = None,
) -> dict[str, int]:
    """Ingest all 9 Olist CSVs as raw strings into MinIO `bronze/<dataset_version>/<table>/`."""
    cfg = settings or get_settings()
    src_dir = input_dir or cfg.raw_data_dir
    ver = dataset_version or cfg.dataset_version
    counts: dict[str, int] = {}

    for table_name, filename in RAW_TABLES.items():
        csv_path = src_dir / filename
        if not csv_path.exists():
            raise FileNotFoundError(f"Missing CSV file: {csv_path}")

        df = (
            spark.read.option("header", "true")
            .option("inferSchema", "false")
            .option("multiLine", "true")
            .option("escape", '"')
            .csv(str(csv_path))
        )
        df = _add_lineage(df, source_file=filename, dataset_version=ver)

        target_uri = cfg.lake_uri("bronze", table_name, dataset_version=ver)
        row_count = df.count()
        df.write.mode("overwrite").parquet(target_uri)
        counts[table_name] = row_count
        print(f"[Bronze][batch] {target_uri}: {row_count:,} rows")

    return counts


def _infer_all_string_schema(spark: SparkSession, csv_file: Path) -> StructType:
    header_df = spark.read.option("header", "true").csv(str(csv_file)).limit(0)
    return StructType([StructField(col, StringType(), True) for col in header_df.columns])


def run_bronze_stream(
    spark: SparkSession,
    landing_dir: Path,
    table_name: str,
    dataset_version: str | None = None,
    once: bool = True,
    settings: Settings | None = None,
) -> None:
    """Stream incoming CSV micro-batches as raw strings into MinIO Bronze Parquet."""
    if table_name not in RAW_TABLES:
        raise ValueError(f"Unknown table '{table_name}'. Expected one of {list(RAW_TABLES)}")

    cfg = settings or get_settings()
    ver = dataset_version or cfg.dataset_version
    landing_dir.mkdir(parents=True, exist_ok=True)

    sample_csvs = sorted(landing_dir.glob("*.csv"))
    if not sample_csvs:
        raise FileNotFoundError(
            f"Drop at least one CSV into {landing_dir} before starting stream ingestion."
        )

    schema = _infer_all_string_schema(spark, sample_csvs[0])
    target_uri = cfg.lake_uri("bronze", table_name, dataset_version=ver)
    checkpoint_uri = f"s3a://{cfg.minio_bucket}/_checkpoints/bronze/{ver}/{table_name}"

    stream_df = (
        spark.readStream.option("header", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .option("maxFilesPerTrigger", 1)
        .schema(schema)
        .csv(str(landing_dir))
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_dataset_version", F.lit(ver))
        .withColumn("_ingested_at", F.current_timestamp())
    )

    writer = (
        stream_df.writeStream.format("parquet")
        .option("path", target_uri)
        .option("checkpointLocation", checkpoint_uri)
        .outputMode("append")
    )
    query = writer.trigger(availableNow=True).start() if once else writer.start()
    query.awaitTermination()
    print(f"[Bronze][stream] Streamed micro-batches into {target_uri}")

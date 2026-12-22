"""Bronze layer ingestion: Raw CSVs -> MinIO S3A Parquet (all-string + lineage).

All business columns are intentionally kept as raw StringType (`chuỗi thô, giữ nguyên`)
so corrupted dates/numbers in injected-bug datasets are preserved for M1 EDA & M3 DQ
rather than silently cast to NULL during ingestion.
"""

from __future__ import annotations

import csv
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import TYPE_CHECKING

from src.common.config import Settings, get_settings
from src.common.logging_utils import generate_run_id, get_logger

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.types import StructType

logger = get_logger(__name__)

CORRUPT_RECORD_COLUMN = "_corrupt_record"
MULTILINE_TABLES: frozenset[str] = frozenset({"order_reviews"})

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

EXPECTED_COLUMNS: dict[str, tuple[str, ...]] = {
    "orders": (
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ),
    "customers": (
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    ),
    "order_items": (
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
    ),
    "order_payments": (
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
    ),
    "order_reviews": (
        "review_id",
        "order_id",
        "review_score",
        "review_comment_title",
        "review_comment_message",
        "review_creation_date",
        "review_answer_timestamp",
    ),
    "products": (
        "product_id",
        "product_category_name",
        "product_name_lenght",
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    ),
    "sellers": (
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
    ),
    "geolocation": (
        "geolocation_zip_code_prefix",
        "geolocation_lat",
        "geolocation_lng",
        "geolocation_city",
        "geolocation_state",
    ),
    "product_category_name_translation": (
        "product_category_name",
        "product_category_name_english",
    ),
}


def read_csv_header(csv_path: Path) -> list[str]:
    """Read and normalize CSV header column names (stripping UTF-8 BOM)."""
    with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        try:
            raw_header = next(reader)
        except StopIteration as exc:
            raise ValueError(f"CSV file has no header row: {csv_path}") from exc

    columns = [col.lstrip("\ufeff").strip() for col in raw_header]
    if not columns or any(col == "" for col in columns):
        raise ValueError(f"CSV file contains empty header column name: {csv_path}")
    return columns


def validate_table_columns(table_name: str, columns: list[str]) -> None:
    """Validate that all required columns for a Bronze table are present."""
    if table_name not in EXPECTED_COLUMNS:
        raise ValueError(f"Unknown table '{table_name}'. Expected one of {list(EXPECTED_COLUMNS)}")
    missing = sorted(set(EXPECTED_COLUMNS[table_name]) - set(columns))
    if missing:
        raise ValueError(f"Table '{table_name}' is missing required columns: {', '.join(missing)}")


def _build_all_string_schema(columns: list[str]) -> StructType:
    from pyspark.sql.types import StringType, StructField, StructType

    fields = [StructField(col, StringType(), True) for col in columns]
    if CORRUPT_RECORD_COLUMN not in columns:
        fields.append(StructField(CORRUPT_RECORD_COLUMN, StringType(), True))
    return StructType(fields)


def _add_lineage(df: DataFrame, source_file: str, dataset_version: str) -> DataFrame:
    from pyspark.sql import functions as F

    return (
        df.withColumn("_source_file", F.lit(source_file))
        .withColumn("_dataset_version", F.lit(dataset_version))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def _ingest_single_table(
    spark: SparkSession,
    table_name: str,
    filename: str,
    csv_path: Path,
    header_cols: list[str],
    target_uri: str,
    dataset_version: str,
    run_id: str,
) -> tuple[str, int, int, float]:
    from pyspark.sql import functions as F

    started_at = time.monotonic()
    schema = _build_all_string_schema(header_cols)

    reader = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_RECORD_COLUMN)
        .option("escape", '"')
        .option("encoding", "UTF-8")
    )
    if table_name in MULTILINE_TABLES:
        reader = reader.option("multiLine", "true")

    df = reader.schema(schema).csv(str(csv_path))
    df = _add_lineage(df, source_file=filename, dataset_version=dataset_version)
    df.write.mode("overwrite").parquet(target_uri)

    # Read counts from the written Parquet footer/column in a single pass
    stats = (
        spark.read.parquet(target_uri)
        .agg(
            F.count(F.lit(1)).alias("row_count"),
            F.sum(F.when(F.col(CORRUPT_RECORD_COLUMN).isNotNull(), 1).otherwise(0)).alias(
                "corrupt_count"
            ),
        )
        .collect()[0]
    )
    row_count = int(stats["row_count"] or 0)
    corrupt_count = int(stats["corrupt_count"] or 0)
    elapsed_s = time.monotonic() - started_at

    logger.info(
        "[Bronze][batch] run_id=%s table=%s uri=%s rows=%d corrupt_rows=%d elapsed_s=%.2f",
        run_id,
        table_name,
        target_uri,
        row_count,
        corrupt_count,
        elapsed_s,
    )
    if corrupt_count > 0:
        logger.warning(
            "[Bronze][batch] run_id=%s table=%s captured %d corrupt record(s) in %s",
            run_id,
            table_name,
            corrupt_count,
            CORRUPT_RECORD_COLUMN,
        )
    return table_name, row_count, corrupt_count, elapsed_s


def run_bronze_batch(
    spark: SparkSession,
    input_dir: Path | None = None,
    dataset_version: str | None = None,
    settings: Settings | None = None,
    max_workers: int = 4,
    run_id: str | None = None,
    output_dir: Path | None = None,
) -> dict[str, int]:
    """Ingest all 9 Olist CSVs as raw strings into MinIO `bronze/<dataset_version>/<table>/`."""
    cfg = settings or get_settings()
    src_dir = input_dir or cfg.raw_data_dir
    ver = dataset_version or cfg.dataset_version
    active_run_id = run_id or generate_run_id("bronze")

    # Fail fast: verify every CSV exists and satisfies the expected header contract
    tasks: list[tuple[str, str, Path, list[str], str]] = []
    for table_name, filename in RAW_TABLES.items():
        csv_path = src_dir / filename
        if not csv_path.exists():
            raise FileNotFoundError(f"Missing CSV file: {csv_path}")
        header_cols = read_csv_header(csv_path)
        validate_table_columns(table_name, header_cols)
        target_uri = (
            str(output_dir / ver / table_name)
            if output_dir is not None
            else cfg.lake_uri("bronze", table_name, dataset_version=ver)
        )
        tasks.append((table_name, filename, csv_path, header_cols, target_uri))

    results: dict[str, int] = {}
    if max_workers <= 1:
        for table_name, filename, csv_path, header_cols, target_uri in tasks:
            _, row_count, _, _ = _ingest_single_table(
                spark=spark,
                table_name=table_name,
                filename=filename,
                csv_path=csv_path,
                header_cols=header_cols,
                target_uri=target_uri,
                dataset_version=ver,
                run_id=active_run_id,
            )
            results[table_name] = row_count
    else:
        worker_count = min(max_workers, len(tasks))
        with ThreadPoolExecutor(max_workers=worker_count) as executor:
            futures = [
                executor.submit(
                    _ingest_single_table,
                    spark,
                    table_name,
                    filename,
                    csv_path,
                    header_cols,
                    target_uri,
                    ver,
                    active_run_id,
                )
                for table_name, filename, csv_path, header_cols, target_uri in tasks
            ]
            for future in as_completed(futures):
                table_name, row_count, _, _ = future.result()
                results[table_name] = row_count

    return {table_name: results[table_name] for table_name in RAW_TABLES}


def run_bronze_stream(
    spark: SparkSession,
    landing_dir: Path,
    table_name: str,
    dataset_version: str | None = None,
    once: bool = True,
    settings: Settings | None = None,
    max_files_per_trigger: int | None = None,
    run_id: str | None = None,
    output_dir: Path | None = None,
    checkpoint_dir: Path | None = None,
) -> None:
    """Stream incoming CSV micro-batches as raw strings into MinIO Bronze Parquet."""
    from pyspark.sql import functions as F

    if table_name not in RAW_TABLES:
        raise ValueError(f"Unknown table '{table_name}'. Expected one of {list(RAW_TABLES)}")

    cfg = settings or get_settings()
    ver = dataset_version or cfg.dataset_version
    active_run_id = run_id or generate_run_id("bronze_stream")
    landing_dir.mkdir(parents=True, exist_ok=True)

    sample_csvs = sorted(landing_dir.glob("*.csv"))
    if not sample_csvs:
        raise FileNotFoundError(
            f"Drop at least one CSV into {landing_dir} before starting stream ingestion."
        )

    header_cols = read_csv_header(sample_csvs[0])
    validate_table_columns(table_name, header_cols)
    schema = _build_all_string_schema(header_cols)

    target_uri = (
        str(output_dir / ver / table_name)
        if output_dir is not None
        else cfg.lake_uri("bronze", table_name, dataset_version=ver)
    )
    checkpoint_uri = (
        str(checkpoint_dir / ver / table_name)
        if checkpoint_dir is not None
        else f"s3a://{cfg.minio_bucket}/_checkpoints/bronze/{ver}/{table_name}"
    )

    started_at = time.monotonic()
    reader = (
        spark.readStream.option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_RECORD_COLUMN)
        .option("escape", '"')
        .option("encoding", "UTF-8")
    )
    if table_name in MULTILINE_TABLES:
        reader = reader.option("multiLine", "true")
    if max_files_per_trigger is not None:
        reader = reader.option("maxFilesPerTrigger", max_files_per_trigger)

    stream_df = (
        reader.schema(schema)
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

    elapsed_s = time.monotonic() - started_at
    logger.info(
        "[Bronze][stream] run_id=%s table=%s uri=%s checkpoint=%s once=%s elapsed_s=%.2f",
        active_run_id,
        table_name,
        target_uri,
        checkpoint_uri,
        once,
        elapsed_s,
    )

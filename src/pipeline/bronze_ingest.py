"""Bronze layer ingestion: Raw CSVs -> MinIO S3A Parquet (all-string + lineage).

All business columns are intentionally kept as raw StringType (`chuỗi thô, giữ nguyên`)
so corrupted dates/numbers in injected-bug datasets are preserved for M1 EDA & M3 DQ
rather than silently cast to NULL during ingestion.
"""

from __future__ import annotations

import csv
import threading
import time
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import TYPE_CHECKING

from src.common.config import Settings, get_settings, validate_required_columns
from src.common.db import make_dq_check
from src.common.logging_utils import generate_run_id, get_logger

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.types import StructType

logger = get_logger(__name__)

# Số dòng của bộ Olist gốc trên Kaggle (`docs/m1/m1_tonghop_report.md`, mục 1.1).
RAW_ROW_COUNTS: dict[str, int] = {
    "orders": 99_441,
    "order_items": 112_650,
    "order_payments": 103_886,
    "order_reviews": 99_224,
    "customers": 99_441,
    "products": 32_951,
    "sellers": 3_095,
    "geolocation": 1_000_163,
    "product_category_name_translation": 71,
}
CORRUPT_RECORD_COLUMN = "_corrupt_record"
# Only `order_reviews` has embedded newlines in quoted fields (review_comment_message).
# Disabling `multiLine` on the other 8 tables lets Spark split large CSVs across cores.
# Any unexpected embedded newline in another table surfaces in `_corrupt_record`
# (and fails fast by default when `fail_on_corrupt=True`).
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
    duplicates = _find_duplicate_columns(columns)
    if duplicates:
        raise ValueError(
            f"CSV file contains duplicate header column(s) ({', '.join(duplicates)}): {csv_path}"
        )
    return columns


def _find_duplicate_columns(columns: list[str]) -> list[str]:
    seen: set[str] = set()
    duplicates: list[str] = []
    for col in columns:
        if col in seen and col not in duplicates:
            duplicates.append(col)
        seen.add(col)
    return duplicates


def validate_table_columns(table_name: str, columns: list[str]) -> None:
    """Validate that all required columns for a Bronze table are present and unique."""
    if table_name not in EXPECTED_COLUMNS:
        raise ValueError(f"Unknown table '{table_name}'. Expected one of {list(EXPECTED_COLUMNS)}")
    validate_required_columns(
        columns,
        table_name,
        EXPECTED_COLUMNS[table_name],
        check_duplicates=True,
        context="Bronze",
    )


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


def _count_and_validate_corrupt(
    df: DataFrame,
    *,
    first_col: str,
    table_name: str,
    target_uri: str,
    run_id: str,
    mode: str,
    fail_on_corrupt: bool,
    batch_id: int | None = None,
    on_counts: Callable[[int, int], None] | None = None,
) -> tuple[int, int]:
    """Count rows and `_corrupt_record` rows in one pass; warn or fail before write."""
    from pyspark.sql import functions as F

    # Reference a real CSV column alongside `_corrupt_record` so Spark's CSV
    # analyzer allows the aggregation before any Parquet write occurs.
    stats = df.agg(
        F.count(F.coalesce(F.col(first_col), F.lit(""))).alias("row_count"),
        F.sum(F.when(F.col(CORRUPT_RECORD_COLUMN).isNotNull(), 1).otherwise(0)).alias(
            "corrupt_count"
        ),
    ).collect()[0]
    row_count = int(stats["row_count"] or 0)
    corrupt_count = int(stats["corrupt_count"] or 0)
    if on_counts is not None:
        on_counts(row_count, corrupt_count)

    if corrupt_count > 0:
        if batch_id is not None:
            logger.warning(
                "[Bronze][%s] run_id=%s table=%s batch_id=%d captured %d corrupt record(s) in %s",
                mode,
                run_id,
                table_name,
                batch_id,
                corrupt_count,
                CORRUPT_RECORD_COLUMN,
            )
            error_msg = (
                f"Stream table '{table_name}' batch {batch_id} contains {corrupt_count} "
                f"corrupt CSV record(s) (fail_on_corrupt=True); aborting write to {target_uri}."
            )
        else:
            logger.warning(
                "[Bronze][%s] run_id=%s table=%s captured %d corrupt record(s) in %s",
                mode,
                run_id,
                table_name,
                corrupt_count,
                CORRUPT_RECORD_COLUMN,
            )
            error_msg = (
                f"Table '{table_name}' contains {corrupt_count} corrupt CSV record(s) "
                f"(fail_on_corrupt=True); aborting write to {target_uri}."
            )
        if fail_on_corrupt:
            raise ValueError(error_msg)

    return row_count, corrupt_count


def _ingest_single_table(
    spark: SparkSession,
    table_name: str,
    filename: str,
    csv_path: Path,
    header_cols: list[str],
    target_uri: str,
    dataset_version: str,
    run_id: str,
    fail_on_corrupt: bool = True,
    on_counts: Callable[[int, int], None] | None = None,
) -> tuple[str, int, int, float]:
    from pyspark import StorageLevel

    started_at = time.monotonic()
    schema = _build_all_string_schema(header_cols)
    sc = spark.sparkContext
    sc.setJobGroup(run_id, f"bronze:{table_name}", interruptOnCancel=True)
    df: DataFrame | None = None
    try:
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
        df.persist(StorageLevel.MEMORY_AND_DISK)

        row_count, corrupt_count = _count_and_validate_corrupt(
            df,
            first_col=header_cols[0],
            table_name=table_name,
            target_uri=target_uri,
            run_id=run_id,
            mode="batch",
            fail_on_corrupt=fail_on_corrupt,
            on_counts=on_counts,
        )

        df.write.mode("overwrite").parquet(target_uri)
    finally:
        if df is not None:
            df.unpersist()
        sc.setLocalProperty("spark.jobGroup.id", None)
        sc.setLocalProperty("spark.job.description", None)
        sc.setLocalProperty("spark.job.interruptOnCancel", None)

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
    return table_name, row_count, corrupt_count, elapsed_s


def build_bronze_dq_checks(
    row_counts: Mapping[str, int],
    corrupt_counts: Mapping[str, int],
) -> list[dict[str, object]]:
    """Build structured P0 DQ checks for Bronze table row counts and corrupt CSV records."""
    checks: list[dict[str, object]] = []
    for table, raw_rows in row_counts.items():
        rows = int(raw_rows)
        corrupt = int(corrupt_counts.get(table, 0))
        target = f"bronze.{table}"
        checks.append(
            make_dq_check(
                "non_empty_bronze",
                target,
                "P0",
                rows > 0,
                0 if rows > 0 else 1,
                f"Table has {rows} row(s).",
            )
        )
        checks.append(
            make_dq_check(
                "bronze_corrupt_records",
                target,
                "P0",
                corrupt == 0,
                corrupt,
                f"Captured {corrupt} corrupt CSV row(s) in {CORRUPT_RECORD_COLUMN}.",
            )
        )
    return checks


def build_raw_row_checks(
    row_counts: Mapping[str, int], dataset_version: str
) -> list[dict[str, object]]:
    """So số dòng raw với bộ Olist gốc. File gốc cố định nên lệch dòng nào cũng cảnh báo (P1)."""
    if dataset_version.startswith("sample"):
        return []
    checks = []
    for table, expected in RAW_ROW_COUNTS.items():
        rows = int(row_counts.get(table, 0))
        diff = rows - expected
        checks.append(
            make_dq_check(
                "raw_row_count",
                f"bronze.{table}",
                "P1",
                diff == 0,
                abs(diff),
                f"rows={rows}, original={expected} ({diff / expected:+.2%}).",
            )
        )
    return checks


def run_bronze_batch(
    spark: SparkSession,
    input_dir: Path | None = None,
    dataset_version: str | None = None,
    settings: Settings | None = None,
    max_workers: int = 4,
    run_id: str | None = None,
    output_dir: Path | None = None,
    fail_on_corrupt: bool = True,
    counts_out: dict[str, int] | None = None,
    corrupt_counts_out: dict[str, int] | None = None,
) -> dict[str, int]:
    """Ingest all 9 Olist CSVs as raw strings into MinIO `bronze/<dataset_version>/<table>/`."""
    if max_workers < 1:
        raise ValueError(f"max_workers must be >= 1, got {max_workers}")

    cfg = settings or get_settings()
    src_dir = input_dir or cfg.raw_data_dir
    ver = dataset_version or cfg.dataset_version
    active_run_id = run_id or generate_run_id("bronze")
    base_uri = str(output_dir / ver) if output_dir is not None else None

    # Fail fast: verify every CSV exists and satisfies the expected header contract
    tasks: list[tuple[str, str, Path, list[str], str]] = []
    for table_name, filename in RAW_TABLES.items():
        csv_path = src_dir / filename
        if not csv_path.exists():
            raise FileNotFoundError(f"Missing CSV file: {csv_path}")
        header_cols = read_csv_header(csv_path)
        validate_table_columns(table_name, header_cols)
        target_uri = cfg.lake_uri("bronze", table_name, dataset_version=ver, base_uri=base_uri)
        tasks.append((table_name, filename, csv_path, header_cols, target_uri))

    out_lock = threading.Lock()

    def _make_recorder(tbl: str) -> Callable[[int, int], None] | None:
        if counts_out is None and corrupt_counts_out is None:
            return None

        def _record(row_count: int, corrupt_count: int) -> None:
            with out_lock:
                if counts_out is not None:
                    counts_out[tbl] = row_count
                if corrupt_counts_out is not None:
                    corrupt_counts_out[tbl] = corrupt_count

        return _record

    results: dict[str, int] = {}
    if max_workers == 1:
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
                fail_on_corrupt=fail_on_corrupt,
                on_counts=_make_recorder(table_name),
            )
            results[table_name] = row_count
    else:
        worker_count = min(max_workers, len(tasks))
        executor = ThreadPoolExecutor(max_workers=worker_count)
        try:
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
                    fail_on_corrupt,
                    _make_recorder(table_name),
                )
                for table_name, filename, csv_path, header_cols, target_uri in tasks
            ]
            for future in as_completed(futures):
                table_name, row_count, _, _ = future.result()
                results[table_name] = row_count
        except Exception:
            spark.sparkContext.cancelJobGroup(active_run_id)
            executor.shutdown(wait=True, cancel_futures=True)
            raise
        else:
            executor.shutdown(wait=True)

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
    fail_on_corrupt: bool = True,
) -> None:
    """Stream incoming CSV micro-batches as raw strings into MinIO Bronze Parquet."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    if table_name not in RAW_TABLES:
        raise ValueError(f"Unknown table '{table_name}'. Expected one of {list(RAW_TABLES)}")
    if max_files_per_trigger is not None and max_files_per_trigger < 1:
        raise ValueError(f"max_files_per_trigger must be >= 1, got {max_files_per_trigger}")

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
    # Spark applies explicit CSV schemas positionally; verify every landing file
    # has the exact same header columns and order before starting the stream.
    for csv_file in sample_csvs[1:]:
        file_cols = read_csv_header(csv_file)
        validate_table_columns(table_name, file_cols)
        if file_cols != header_cols:
            raise ValueError(
                f"Header mismatch in '{csv_file.name}' for table '{table_name}': "
                f"expected {header_cols}, got {file_cols}"
            )
    schema = _build_all_string_schema(header_cols)

    base_uri = str(output_dir / ver) if output_dir is not None else None
    target_uri = cfg.lake_uri("bronze", table_name, dataset_version=ver, base_uri=base_uri)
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

    batch_error: list[Exception] = []

    def _write_micro_batch(batch_df: DataFrame, batch_id: int) -> None:
        batch_df.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            try:
                row_count, _ = _count_and_validate_corrupt(
                    batch_df,
                    first_col=header_cols[0],
                    table_name=table_name,
                    target_uri=target_uri,
                    run_id=active_run_id,
                    mode="stream",
                    fail_on_corrupt=fail_on_corrupt,
                    batch_id=batch_id,
                )
            except ValueError as err:
                batch_error.append(err)
                raise

            if row_count > 0:
                batch_df.write.mode("append").parquet(target_uri)
        finally:
            batch_df.unpersist()

    writer = (
        stream_df.writeStream.foreachBatch(_write_micro_batch)
        .option("checkpointLocation", checkpoint_uri)
        .outputMode("append")
    )
    query = writer.trigger(availableNow=True).start() if once else writer.start()
    try:
        query.awaitTermination()
    except Exception as exc:
        if batch_error:
            raise batch_error[0] from exc
        raise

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

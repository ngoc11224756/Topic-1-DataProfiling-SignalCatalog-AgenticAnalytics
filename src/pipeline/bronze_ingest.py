"""Bronze layer ingestion: CSV -> PostgreSQL `raw.*` (batch or Structured Streaming)."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.common.config import Settings, get_settings
from src.common.spark_pg import write_pg

# Explicit schemas keep zip_code_prefix as StringType (preserving leading zeros)
RAW_TABLE_SPECS: dict[str, tuple[str, StructType]] = {
    "orders": (
        "olist_orders_dataset.csv",
        StructType(
            [
                StructField("order_id", StringType(), True),
                StructField("customer_id", StringType(), True),
                StructField("order_status", StringType(), True),
                StructField("order_purchase_timestamp", TimestampType(), True),
                StructField("order_approved_at", TimestampType(), True),
                StructField("order_delivered_carrier_date", TimestampType(), True),
                StructField("order_delivered_customer_date", TimestampType(), True),
                StructField("order_estimated_delivery_date", TimestampType(), True),
            ]
        ),
    ),
    "customers": (
        "olist_customers_dataset.csv",
        StructType(
            [
                StructField("customer_id", StringType(), True),
                StructField("customer_unique_id", StringType(), True),
                StructField("customer_zip_code_prefix", StringType(), True),
                StructField("customer_city", StringType(), True),
                StructField("customer_state", StringType(), True),
            ]
        ),
    ),
    "order_items": (
        "olist_order_items_dataset.csv",
        StructType(
            [
                StructField("order_id", StringType(), True),
                StructField("order_item_id", IntegerType(), True),
                StructField("product_id", StringType(), True),
                StructField("seller_id", StringType(), True),
                StructField("shipping_limit_date", TimestampType(), True),
                StructField("price", DoubleType(), True),
                StructField("freight_value", DoubleType(), True),
            ]
        ),
    ),
    "order_payments": (
        "olist_order_payments_dataset.csv",
        StructType(
            [
                StructField("order_id", StringType(), True),
                StructField("payment_sequential", IntegerType(), True),
                StructField("payment_type", StringType(), True),
                StructField("payment_installments", IntegerType(), True),
                StructField("payment_value", DoubleType(), True),
            ]
        ),
    ),
    "order_reviews": (
        "olist_order_reviews_dataset.csv",
        StructType(
            [
                StructField("review_id", StringType(), True),
                StructField("order_id", StringType(), True),
                StructField("review_score", IntegerType(), True),
                StructField("review_comment_title", StringType(), True),
                StructField("review_comment_message", StringType(), True),
                StructField("review_creation_date", TimestampType(), True),
                StructField("review_answer_timestamp", TimestampType(), True),
            ]
        ),
    ),
    "products": (
        "olist_products_dataset.csv",
        StructType(
            [
                StructField("product_id", StringType(), True),
                StructField("product_category_name", StringType(), True),
                StructField("product_name_lenght", IntegerType(), True),
                StructField("product_description_lenght", IntegerType(), True),
                StructField("product_photos_qty", IntegerType(), True),
                StructField("product_weight_g", IntegerType(), True),
                StructField("product_length_cm", IntegerType(), True),
                StructField("product_height_cm", IntegerType(), True),
                StructField("product_width_cm", IntegerType(), True),
            ]
        ),
    ),
    "sellers": (
        "olist_sellers_dataset.csv",
        StructType(
            [
                StructField("seller_id", StringType(), True),
                StructField("seller_zip_code_prefix", StringType(), True),
                StructField("seller_city", StringType(), True),
                StructField("seller_state", StringType(), True),
            ]
        ),
    ),
    "geolocation": (
        "olist_geolocation_dataset.csv",
        StructType(
            [
                StructField("geolocation_zip_code_prefix", StringType(), True),
                StructField("geolocation_lat", DoubleType(), True),
                StructField("geolocation_lng", DoubleType(), True),
                StructField("geolocation_city", StringType(), True),
                StructField("geolocation_state", StringType(), True),
            ]
        ),
    ),
    "product_category_name_translation": (
        "product_category_name_translation.csv",
        StructType(
            [
                StructField("product_category_name", StringType(), True),
                StructField("product_category_name_english", StringType(), True),
            ]
        ),
    ),
}


def run_bronze_batch(
    spark: SparkSession,
    input_dir: Path | None = None,
    settings: Settings | None = None,
) -> dict[str, int]:
    """Load all 9 Olist CSVs into PostgreSQL `raw.*` in batch mode."""
    cfg = settings or get_settings()
    src_dir = input_dir or cfg.raw_data_dir
    counts: dict[str, int] = {}

    for table_name, (filename, schema) in RAW_TABLE_SPECS.items():
        csv_path = src_dir / filename
        if not csv_path.exists():
            raise FileNotFoundError(f"Missing CSV file: {csv_path}")

        df = (
            spark.read.option("header", "true")
            .option("multiLine", "true")
            .option("escape", '"')
            .schema(schema)
            .csv(str(csv_path))
        )
        row_count = df.count()
        write_pg(df, f"raw.{table_name}", mode="overwrite", truncate=True, settings=cfg)
        counts[table_name] = row_count
        print(f"[Bronze][batch] raw.{table_name}: loaded {row_count:,} rows")

    return counts


def run_bronze_stream(
    spark: SparkSession,
    landing_dir: Path,
    table_name: str,
    checkpoint_dir: Path,
    once: bool = True,
    settings: Settings | None = None,
) -> None:
    """Stream incoming CSV files from `landing_dir` into PostgreSQL `raw.<table_name>`.

    Drop CSV batches into `landing_dir` and run with `once=False` for continuous
    micro-batch streaming, or `once=True` (availableNow) to drain pending files.
    """
    if table_name not in RAW_TABLE_SPECS:
        raise ValueError(f"Unknown table '{table_name}'. Expected one of {list(RAW_TABLE_SPECS)}")

    cfg = settings or get_settings()
    _, schema = RAW_TABLE_SPECS[table_name]
    landing_dir.mkdir(parents=True, exist_ok=True)
    checkpoint_dir.mkdir(parents=True, exist_ok=True)

    stream_df = (
        spark.readStream.option("header", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .option("maxFilesPerTrigger", 1)
        .schema(schema)
        .csv(str(landing_dir))
    )

    def _write_batch(batch_df: DataFrame, batch_id: int) -> None:
        batch_count = batch_df.count()
        if batch_count == 0:
            return
        write_pg(
            batch_df,
            f"raw.{table_name}",
            mode="append",
            truncate=False,
            settings=cfg,
        )
        print(f"[Bronze][stream] raw.{table_name} batch={batch_id}: appended {batch_count:,} rows")

    writer = stream_df.writeStream.foreachBatch(_write_batch).option(
        "checkpointLocation", str(checkpoint_dir)
    )
    query = writer.trigger(availableNow=True).start() if once else writer.start()
    query.awaitTermination()

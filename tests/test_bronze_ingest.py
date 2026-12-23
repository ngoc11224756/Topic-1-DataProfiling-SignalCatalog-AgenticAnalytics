"""PySpark integration tests for Bronze batch and streaming ingestion."""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

from src.common.config import Settings
from src.pipeline.bronze_ingest import (
    CORRUPT_RECORD_COLUMN,
    RAW_TABLES,
    run_bronze_batch,
    run_bronze_stream,
)

pytest.importorskip("pyspark")
_MISSING_WINDOWS_HADOOP = sys.platform == "win32" and not os.environ.get("HADOOP_HOME")
pytestmark = pytest.mark.skipif(
    _MISSING_WINDOWS_HADOOP,
    reason=(
        "PySpark Parquet/streaming tests require HADOOP_HOME on Windows. "
        "Run via: docker compose --env-file .env -f docker/docker-compose.yml "
        "run --rm --entrypoint pytest pyspark-etl -v"
    ),
)


@pytest.fixture(scope="module")
def spark() -> Iterator[object]:
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.appName("test-bronze-ingest")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()


def _make_settings(tmp_path: Path) -> Settings:
    return Settings(
        minio_endpoint="http://localhost:9000",
        minio_user="test_user",
        minio_password="test_password",
        minio_bucket="olist-lake",
        postgres_host="localhost",
        postgres_port=5432,
        postgres_db="olist_analytics",
        postgres_user="test_user",
        postgres_password="test_password",
        postgres_agent_user="agent_reader",
        postgres_agent_password="",
        spark_master="local[2]",
        spark_app_name="test-bronze-ingest",
        spark_driver_memory="1g",
        spark_packages="",
        spark_s3a_magic_committer=False,
        raw_data_dir=tmp_path / "raw",
        lake_dir=tmp_path / "lake",
        sample_data_dir=tmp_path / "sample",
        migrations_dir=tmp_path / "migrations",
        dataset_version="test_v1",
        as_of_date="2018-08-31",
    )


def _write_all_raw_csvs(raw_dir: Path, include_corrupt: bool = False) -> dict[str, int]:
    raw_dir.mkdir(parents=True, exist_ok=True)
    orders_csv = (
        '"order_id","customer_id","order_status","order_purchase_timestamp",'
        '"order_approved_at","order_delivered_carrier_date",'
        '"order_delivered_customer_date","order_estimated_delivery_date"\n'
        '"o1","c1","delivered","2018-01-01 00:00:00","2018-01-01 01:00:00",'
        '"2018-01-02 00:00:00","2018-01-05 00:00:00","2018-01-10 00:00:00"\n'
    )
    if include_corrupt:
        orders_csv += (
            "o2,c2,delivered,2018-01-02,2018-01-02,2018-01-03,2018-01-04,2018-01-05,EXTRA_BAD_COL\n"
        )
    text_fixtures: dict[str, str] = {
        "orders": orders_csv,
        "customers": (
            '"customer_id","customer_unique_id","customer_zip_code_prefix",'
            '"customer_city","customer_state"\n'
            '"c1","u1","01001","sao paulo","SP"\n'
        ),
        "order_items": (
            '"order_id","order_item_id","product_id","seller_id",'
            '"shipping_limit_date","price","freight_value"\n'
            '"o1","1","p1","s1","2018-01-02 00:00:00","BAD_PRICE","12.50"\n'
        ),
        "order_payments": (
            '"order_id","payment_sequential","payment_type",'
            '"payment_installments","payment_value"\n'
            '"o1","1","credit_card","1","100.00"\n'
        ),
        "order_reviews": (
            '"review_id","order_id","review_score","review_comment_title",'
            '"review_comment_message","review_creation_date","review_answer_timestamp"\n'
            '"r1","o1","5","Great","Line one\nLine two",'
            '"2018-01-05 00:00:00","2018-01-06 00:00:00"\n'
        ),
        "products": (
            '"product_id","product_category_name","product_name_lenght",'
            '"product_description_lenght","product_photos_qty","product_weight_g",'
            '"product_length_cm","product_height_cm","product_width_cm"\n'
            '"p1","cama_mesa_banho","20","100","1","500","10","10","10"\n'
        ),
        "sellers": (
            '"seller_id","seller_zip_code_prefix","seller_city","seller_state"\n'
            '"s1","01001","sao paulo","SP"\n'
        ),
        "geolocation": (
            '"geolocation_zip_code_prefix","geolocation_lat","geolocation_lng",'
            '"geolocation_city","geolocation_state"\n'
            '"01001","-23.55","-46.63","sao paulo","SP"\n'
        ),
    }

    for table_name, content in text_fixtures.items():
        (raw_dir / RAW_TABLES[table_name]).write_text(content, encoding="utf-8", newline="\n")

    translation_path = raw_dir / RAW_TABLES["product_category_name_translation"]
    translation_path.write_bytes(
        b"\xef\xbb\xbfproduct_category_name,product_category_name_english\n"
        b"cama_mesa_banho,bed_bath_table\n"
    )

    return {
        "orders": 2 if include_corrupt else 1,
        "customers": 1,
        "order_items": 1,
        "order_payments": 1,
        "order_reviews": 1,
        "products": 1,
        "sellers": 1,
        "geolocation": 1,
        "product_category_name_translation": 1,
    }


def test_run_bronze_batch_all_tables(spark: object, tmp_path: Path) -> None:
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    raw_dir = tmp_path / "raw"
    output_dir = tmp_path / "bronze"
    expected_counts = _write_all_raw_csvs(raw_dir, include_corrupt=False)
    settings = _make_settings(tmp_path)

    counts = run_bronze_batch(
        spark=spark,
        input_dir=raw_dir,
        dataset_version="test_v1",
        settings=settings,
        max_workers=4,
        run_id="test_run_batch",
        output_dir=output_dir,
    )
    assert counts == expected_counts

    for table_name in RAW_TABLES:
        df = spark.read.parquet(str(output_dir / "test_v1" / table_name))
        assert {"_source_file", "_dataset_version", "_ingested_at", CORRUPT_RECORD_COLUMN}.issubset(
            df.columns
        )
        versions = {row["_dataset_version"] for row in df.select("_dataset_version").collect()}
        assert versions == {"test_v1"}
        assert df.filter(F.col(CORRUPT_RECORD_COLUMN).isNotNull()).count() == 0

    translation_df = spark.read.parquet(
        str(output_dir / "test_v1" / "product_category_name_translation")
    )
    assert "product_category_name" in translation_df.columns
    assert "\ufeffproduct_category_name" not in translation_df.columns

    reviews_df = spark.read.parquet(str(output_dir / "test_v1" / "order_reviews"))
    review_rows = reviews_df.select("review_comment_message").collect()
    assert len(review_rows) == 1
    assert review_rows[0]["review_comment_message"] == "Line one\nLine two"

    items_df = spark.read.parquet(str(output_dir / "test_v1" / "order_items"))
    assert isinstance(items_df.schema["price"].dataType, StringType)
    assert items_df.select("price").collect()[0]["price"] == "BAD_PRICE"

    orders_df = spark.read.parquet(str(output_dir / "test_v1" / "orders"))
    order_rows = orders_df.select("order_id", CORRUPT_RECORD_COLUMN).collect()
    assert len(order_rows) == 1
    assert order_rows[0]["order_id"] == "o1"
    assert order_rows[0][CORRUPT_RECORD_COLUMN] is None


def test_run_bronze_batch_allow_corrupt_captures_corrupt_record(
    spark: object, tmp_path: Path
) -> None:
    raw_dir = tmp_path / "raw"
    output_dir = tmp_path / "bronze_allow"
    expected_counts = _write_all_raw_csvs(raw_dir, include_corrupt=True)
    settings = _make_settings(tmp_path)

    counts = run_bronze_batch(
        spark=spark,
        input_dir=raw_dir,
        dataset_version="test_v1",
        settings=settings,
        max_workers=4,
        run_id="test_run_allow_corrupt",
        output_dir=output_dir,
        fail_on_corrupt=False,
    )
    assert counts == expected_counts

    orders_df = spark.read.parquet(str(output_dir / "test_v1" / "orders"))
    order_rows = orders_df.select("order_id", CORRUPT_RECORD_COLUMN).collect()
    assert len(order_rows) == 2
    valid_rows = [row for row in order_rows if row[CORRUPT_RECORD_COLUMN] is None]
    corrupt_rows = [row for row in order_rows if row[CORRUPT_RECORD_COLUMN] is not None]
    assert len(valid_rows) == 1
    assert valid_rows[0]["order_id"] == "o1"
    assert len(corrupt_rows) == 1
    assert "EXTRA_BAD_COL" in corrupt_rows[0][CORRUPT_RECORD_COLUMN]


def test_run_bronze_stream_available_now(spark: object, tmp_path: Path) -> None:
    from pyspark.sql.types import StringType

    landing_dir = tmp_path / "landing" / "orders"
    landing_dir.mkdir(parents=True, exist_ok=True)
    output_dir = tmp_path / "bronze_stream"
    checkpoint_dir = tmp_path / "checkpoints"
    settings = _make_settings(tmp_path)

    header = (
        '"order_id","customer_id","order_status","order_purchase_timestamp",'
        '"order_approved_at","order_delivered_carrier_date",'
        '"order_delivered_customer_date","order_estimated_delivery_date"\n'
    )
    (landing_dir / "orders_part1.csv").write_text(
        header + '"o1","c1","delivered","2018-01-01 00:00:00","2018-01-01 01:00:00",'
        '"2018-01-02 00:00:00","2018-01-05 00:00:00","2018-01-10 00:00:00"\n',
        encoding="utf-8",
        newline="\n",
    )
    (landing_dir / "orders_part2.csv").write_text(
        header + '"o2","c2","shipped","2018-01-02 00:00:00","2018-01-02 01:00:00",'
        '"2018-01-03 00:00:00","","2018-01-12 00:00:00"\n',
        encoding="utf-8",
        newline="\n",
    )

    run_bronze_stream(
        spark=spark,
        landing_dir=landing_dir,
        table_name="orders",
        dataset_version="stream_v1",
        once=True,
        settings=settings,
        run_id="test_run_stream",
        output_dir=output_dir,
        checkpoint_dir=checkpoint_dir,
    )

    df = spark.read.parquet(str(output_dir / "stream_v1" / "orders"))
    assert df.count() == 2
    assert CORRUPT_RECORD_COLUMN in df.columns
    assert {"_source_file", "_dataset_version", "_ingested_at"}.issubset(df.columns)
    for field in df.schema.fields:
        if field.name != "_ingested_at":
            assert isinstance(field.dataType, StringType)


@pytest.mark.parametrize("max_workers", [1, 4])
def test_run_bronze_batch_fail_on_corrupt_aborts_before_write(
    spark: object, tmp_path: Path, max_workers: int
) -> None:
    raw_dir = tmp_path / "raw"
    output_dir = tmp_path / "bronze_fail"
    _write_all_raw_csvs(raw_dir, include_corrupt=True)
    settings = _make_settings(tmp_path)

    # Default behavior (no fail_on_corrupt arg) must fail fast on corrupt CSV rows.
    with pytest.raises(ValueError, match="corrupt CSV record"):
        run_bronze_batch(
            spark=spark,
            input_dir=raw_dir,
            dataset_version="test_v1",
            settings=settings,
            max_workers=max_workers,
            run_id=f"test_run_fail_corrupt_{max_workers}",
            output_dir=output_dir,
        )

    assert not (output_dir / "test_v1" / "orders").exists()


def test_run_bronze_stream_rejects_mismatched_landing_headers(
    spark: object, tmp_path: Path
) -> None:
    landing_dir = tmp_path / "landing_mismatch" / "sellers"
    landing_dir.mkdir(parents=True, exist_ok=True)
    settings = _make_settings(tmp_path)

    (landing_dir / "part1.csv").write_text(
        "seller_id,seller_zip_code_prefix,seller_city,seller_state\ns1,01001,sao paulo,SP\n",
        encoding="utf-8",
        newline="\n",
    )
    # Reordered columns in second landing file must fail fast instead of silently misaligning
    (landing_dir / "part2.csv").write_text(
        "seller_id,seller_city,seller_zip_code_prefix,seller_state\ns2,rio,20000,RJ\n",
        encoding="utf-8",
        newline="\n",
    )

    with pytest.raises(ValueError, match="Header mismatch"):
        run_bronze_stream(
            spark=spark,
            landing_dir=landing_dir,
            table_name="sellers",
            dataset_version="stream_v1",
            once=True,
            settings=settings,
            output_dir=tmp_path / "out",
            checkpoint_dir=tmp_path / "chk",
        )


def test_run_bronze_stream_fail_on_corrupt_raises(spark: object, tmp_path: Path) -> None:
    landing_dir = tmp_path / "landing_corrupt" / "sellers"
    landing_dir.mkdir(parents=True, exist_ok=True)
    output_dir = tmp_path / "out"
    settings = _make_settings(tmp_path)

    (landing_dir / "part1.csv").write_text(
        "seller_id,seller_zip_code_prefix,seller_city,seller_state\n"
        "s1,01001,sao paulo,SP\n"
        "s2,01002,sao paulo,SP,EXTRA_BAD_COL\n",
        encoding="utf-8",
        newline="\n",
    )

    # Default behavior (no fail_on_corrupt arg) must abort before writing Parquet.
    with pytest.raises(ValueError, match="corrupt CSV record"):
        run_bronze_stream(
            spark=spark,
            landing_dir=landing_dir,
            table_name="sellers",
            dataset_version="stream_v1",
            once=True,
            settings=settings,
            output_dir=output_dir,
            checkpoint_dir=tmp_path / "chk",
        )

    assert not (output_dir / "stream_v1" / "sellers").exists()


def test_run_bronze_stream_allow_corrupt_writes_corrupt_record(
    spark: object, tmp_path: Path
) -> None:
    landing_dir = tmp_path / "landing_corrupt_allow" / "sellers"
    landing_dir.mkdir(parents=True, exist_ok=True)
    output_dir = tmp_path / "out_allow"
    settings = _make_settings(tmp_path)

    (landing_dir / "part1.csv").write_text(
        "seller_id,seller_zip_code_prefix,seller_city,seller_state\n"
        "s1,01001,sao paulo,SP\n"
        "s2,01002,sao paulo,SP,EXTRA_BAD_COL\n",
        encoding="utf-8",
        newline="\n",
    )

    run_bronze_stream(
        spark=spark,
        landing_dir=landing_dir,
        table_name="sellers",
        dataset_version="stream_v1",
        once=True,
        settings=settings,
        output_dir=output_dir,
        checkpoint_dir=tmp_path / "chk_allow",
        fail_on_corrupt=False,
    )

    df = spark.read.parquet(str(output_dir / "stream_v1" / "sellers"))
    rows = df.select("seller_id", CORRUPT_RECORD_COLUMN).collect()
    assert len(rows) == 2
    valid_rows = [row for row in rows if row[CORRUPT_RECORD_COLUMN] is None]
    corrupt_rows = [row for row in rows if row[CORRUPT_RECORD_COLUMN] is not None]
    assert len(valid_rows) == 1
    assert valid_rows[0]["seller_id"] == "s1"
    assert len(corrupt_rows) == 1
    assert "EXTRA_BAD_COL" in corrupt_rows[0][CORRUPT_RECORD_COLUMN]


def test_run_all_main_fails_on_corrupt_by_default(
    spark: object, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from src.pipeline import run_all

    raw_dir = tmp_path / "raw"
    output_dir = tmp_path / "cli_bronze"
    _write_all_raw_csvs(raw_dir, include_corrupt=True)

    class _LocalSettings(Settings):
        def lake_uri(
            self,
            layer: str,
            table: str,
            dataset_version: str | None = None,
            as_of_date: str | None = None,
        ) -> str:
            ver = dataset_version or self.dataset_version
            return str(output_dir / ver / table)

    class _NoStopSparkProxy:
        def __init__(self, real_spark: object) -> None:
            self._real_spark = real_spark

        def __getattr__(self, name: str) -> object:
            return getattr(self._real_spark, name)

        def stop(self) -> None:
            pass

    base = _make_settings(tmp_path)
    local_settings = _LocalSettings(**base.__dict__)

    monkeypatch.setattr(run_all, "get_settings", lambda: local_settings)
    monkeypatch.setattr(run_all, "get_spark", lambda settings=None: _NoStopSparkProxy(spark))

    with pytest.raises(ValueError, match="corrupt CSV record"):
        run_all.main(
            ["--skip-migrate", "--input-dir", str(raw_dir), "--dataset-version", "test_v1"]
        )

    assert not (output_dir / "test_v1" / "orders").exists()

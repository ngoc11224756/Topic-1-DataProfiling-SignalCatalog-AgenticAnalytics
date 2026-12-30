"""PySpark integration tests for Bronze batch and streaming ingestion."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from src.common.config import Settings
from src.pipeline.bronze_ingest import (
    CORRUPT_RECORD_COLUMN,
    RAW_TABLES,
    build_bronze_dq_checks,
    run_bronze_batch,
    run_bronze_stream,
)


def test_build_bronze_dq_checks_clean_corrupt_and_empty() -> None:
    checks = build_bronze_dq_checks(
        row_counts={"orders": 100, "customers": 50, "sellers": 0},
        corrupt_counts={"orders": 2, "customers": 0},
    )
    assert len(checks) == 6
    by_key = {(str(c["target_table"]), str(c["rule_name"])): c for c in checks}

    assert by_key[("bronze.orders", "non_empty_bronze")]["passed"] is True
    assert by_key[("bronze.orders", "non_empty_bronze")]["failed_row_count"] == 0
    assert by_key[("bronze.orders", "bronze_corrupt_records")]["passed"] is False
    assert by_key[("bronze.orders", "bronze_corrupt_records")]["failed_row_count"] == 2
    assert by_key[("bronze.orders", "bronze_corrupt_records")]["severity"] == "P0"

    assert by_key[("bronze.customers", "non_empty_bronze")]["passed"] is True
    assert by_key[("bronze.customers", "bronze_corrupt_records")]["passed"] is True
    assert by_key[("bronze.customers", "bronze_corrupt_records")]["failed_row_count"] == 0

    assert by_key[("bronze.sellers", "non_empty_bronze")]["passed"] is False
    assert by_key[("bronze.sellers", "non_empty_bronze")]["failed_row_count"] == 1
    assert by_key[("bronze.sellers", "bronze_corrupt_records")]["passed"] is True
    assert by_key[("bronze.sellers", "bronze_corrupt_records")]["failed_row_count"] == 0


def _write_corrupt_sellers_landing(landing_dir: Path) -> None:
    landing_dir.mkdir(parents=True, exist_ok=True)
    (landing_dir / "part1.csv").write_text(
        "seller_id,seller_zip_code_prefix,seller_city,seller_state\n"
        "s1,01001,sao paulo,SP\n"
        "s2,01002,sao paulo,SP,EXTRA_BAD_COL\n",
        encoding="utf-8",
        newline="\n",
    )


def _assert_corrupt_capture(df: Any, id_col: str, expected_valid_id: str) -> None:
    rows = df.select(id_col, CORRUPT_RECORD_COLUMN).collect()
    assert len(rows) == 2
    valid_rows = [row for row in rows if row[CORRUPT_RECORD_COLUMN] is None]
    corrupt_rows = [row for row in rows if row[CORRUPT_RECORD_COLUMN] is not None]
    assert len(valid_rows) == 1
    assert valid_rows[0][id_col] == expected_valid_id
    assert len(corrupt_rows) == 1
    assert "EXTRA_BAD_COL" in corrupt_rows[0][CORRUPT_RECORD_COLUMN]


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


def test_run_bronze_batch_all_tables(
    spark: Any, tmp_path: Path, make_settings: Callable[..., Settings]
) -> None:
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    raw_dir = tmp_path / "raw"
    output_dir = tmp_path / "bronze"
    expected_counts = _write_all_raw_csvs(raw_dir, include_corrupt=False)
    settings = make_settings()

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


def test_run_bronze_batch_allow_corrupt_captures_corrupt_record(
    spark: Any, tmp_path: Path, make_settings: Callable[..., Settings]
) -> None:
    raw_dir = tmp_path / "raw"
    output_dir = tmp_path / "bronze_allow"
    expected_counts = _write_all_raw_csvs(raw_dir, include_corrupt=True)
    settings = make_settings()

    corrupt_counts: dict[str, int] = {}
    counts = run_bronze_batch(
        spark=spark,
        input_dir=raw_dir,
        dataset_version="test_v1",
        settings=settings,
        max_workers=4,
        run_id="test_run_allow_corrupt",
        output_dir=output_dir,
        fail_on_corrupt=False,
        corrupt_counts_out=corrupt_counts,
    )
    assert counts == expected_counts
    assert corrupt_counts["orders"] == 1
    assert corrupt_counts["customers"] == 0

    orders_df = spark.read.parquet(str(output_dir / "test_v1" / "orders"))
    _assert_corrupt_capture(orders_df, "order_id", "o1")


def test_run_bronze_stream_available_now(
    spark: Any, tmp_path: Path, make_settings: Callable[..., Settings]
) -> None:
    from pyspark.sql.types import StringType

    landing_dir = tmp_path / "landing" / "orders"
    landing_dir.mkdir(parents=True, exist_ok=True)
    output_dir = tmp_path / "bronze_stream"
    checkpoint_dir = tmp_path / "checkpoints"
    settings = make_settings()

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
    spark: Any,
    tmp_path: Path,
    make_settings: Callable[..., Settings],
    max_workers: int,
) -> None:
    raw_dir = tmp_path / "raw"
    output_dir = tmp_path / "bronze_fail"
    _write_all_raw_csvs(raw_dir, include_corrupt=True)
    settings = make_settings()

    partial_counts: dict[str, int] = {}
    corrupt_counts: dict[str, int] = {}
    # Default behavior (no fail_on_corrupt arg) must fail fast on corrupt CSV rows
    # while still populating counts_out / corrupt_counts_out for failure DQ logging.
    with pytest.raises(ValueError, match="corrupt CSV record"):
        run_bronze_batch(
            spark=spark,
            input_dir=raw_dir,
            dataset_version="test_v1",
            settings=settings,
            max_workers=max_workers,
            run_id=f"test_run_fail_corrupt_{max_workers}",
            output_dir=output_dir,
            counts_out=partial_counts,
            corrupt_counts_out=corrupt_counts,
        )

    assert not (output_dir / "test_v1" / "orders").exists()
    assert partial_counts["orders"] == 2
    assert corrupt_counts["orders"] == 1
    failure_checks = build_bronze_dq_checks(partial_counts, corrupt_counts)
    by_key = {(str(c["target_table"]), str(c["rule_name"])): c for c in failure_checks}
    assert by_key[("bronze.orders", "bronze_corrupt_records")]["passed"] is False
    assert by_key[("bronze.orders", "bronze_corrupt_records")]["failed_row_count"] == 1


def test_run_bronze_stream_rejects_mismatched_landing_headers(
    spark: Any, tmp_path: Path, make_settings: Callable[..., Settings]
) -> None:
    landing_dir = tmp_path / "landing_mismatch" / "sellers"
    landing_dir.mkdir(parents=True, exist_ok=True)
    settings = make_settings()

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


def test_run_bronze_stream_fail_on_corrupt_raises(
    spark: Any, tmp_path: Path, make_settings: Callable[..., Settings]
) -> None:
    landing_dir = tmp_path / "landing_corrupt" / "sellers"
    output_dir = tmp_path / "out"
    _write_corrupt_sellers_landing(landing_dir)

    # Default behavior (no fail_on_corrupt arg) must abort before writing Parquet.
    with pytest.raises(ValueError, match="corrupt CSV record"):
        run_bronze_stream(
            spark=spark,
            landing_dir=landing_dir,
            table_name="sellers",
            dataset_version="stream_v1",
            once=True,
            settings=make_settings(),
            output_dir=output_dir,
            checkpoint_dir=tmp_path / "chk",
        )

    assert not (output_dir / "stream_v1" / "sellers").exists()


def test_run_bronze_stream_allow_corrupt_writes_corrupt_record(
    spark: Any, tmp_path: Path, make_settings: Callable[..., Settings]
) -> None:
    landing_dir = tmp_path / "landing_corrupt_allow" / "sellers"
    output_dir = tmp_path / "out_allow"
    _write_corrupt_sellers_landing(landing_dir)

    run_bronze_stream(
        spark=spark,
        landing_dir=landing_dir,
        table_name="sellers",
        dataset_version="stream_v1",
        once=True,
        settings=make_settings(),
        output_dir=output_dir,
        checkpoint_dir=tmp_path / "chk_allow",
        fail_on_corrupt=False,
    )

    df = spark.read.parquet(str(output_dir / "stream_v1" / "sellers"))
    _assert_corrupt_capture(df, "seller_id", "s1")


def test_run_all_main_fails_on_corrupt_by_default(
    spark: Any,
    tmp_path: Path,
    make_settings: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from src.pipeline import run_all

    raw_dir = tmp_path / "raw"
    output_dir = tmp_path / "cli_bronze"
    _write_all_raw_csvs(raw_dir, include_corrupt=True)

    monkeypatch.setattr(
        Settings,
        "lake_uri",
        lambda self, layer, table, dataset_version=None, base_uri=None: str(
            output_dir / (dataset_version or self.dataset_version) / table
        ),
    )
    monkeypatch.setattr(spark, "stop", lambda: None)
    monkeypatch.setattr(run_all, "get_settings", make_settings)
    monkeypatch.setattr(run_all, "get_spark", lambda settings=None: spark)

    with pytest.raises(ValueError, match="corrupt CSV record"):
        run_all.main(
            [
                "--skip-migrate",
                "--skip-dq-log",
                "--input-dir",
                str(raw_dir),
                "--dataset-version",
                "test_v1",
            ]
        )

    assert not (output_dir / "test_v1" / "orders").exists()

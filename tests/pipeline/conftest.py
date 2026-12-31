"""Shared fixtures for pipeline unit and PySpark integration tests."""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Iterator
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from src.common.config import Settings


@pytest.fixture(scope="session")
def spark() -> Iterator[Any]:
    """Session-scoped local SparkSession (ANSI mode, UTC), skipped without PySpark/HADOOP_HOME."""
    pytest.importorskip("pyspark")
    if sys.platform == "win32" and not os.environ.get("HADOOP_HOME"):
        pytest.skip(
            "PySpark Parquet/streaming tests require HADOOP_HOME on Windows. "
            "Run via: docker compose --env-file .env -f docker/docker-compose.yml "
            "run --rm --entrypoint pytest pyspark-etl -v"
        )

    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.appName("test-olist-pipeline")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()


@pytest.fixture
def make_settings(tmp_path: Path) -> Callable[..., Settings]:
    """Factory fixture returning a local test Settings object rooted at tmp_path."""

    def _make(
        *,
        app_name: str = "test-olist-pipeline",
        dataset_version: str = "test_v1",
    ) -> Settings:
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
            spark_app_name=app_name,
            spark_driver_memory="1g",
            spark_packages="",
            spark_s3a_magic_committer=False,
            raw_data_dir=tmp_path / "raw",
            lake_dir=tmp_path / "lake",
            sample_data_dir=tmp_path / "sample",
            migrations_dir=tmp_path / "migrations",
            dataset_version=dataset_version,
            as_of_date="2018-08-31",
        )

    return _make


_GOLD_FIXTURE_END = datetime(2018, 8, 31, 12)
_GOLD_FIXTURE_ORDER_SCHEMA = (
    "order_id string, customer_unique_id string, customer_state string, order_status string, "
    "order_purchase_ts timestamp, order_carrier_ts timestamp, order_delivered_ts timestamp, "
    "order_estimated_ts timestamp, item_count int, distinct_seller_count int, "
    "items_price_total decimal(12,2), max_installments int, "
    "primary_payment_type string, has_timestamp_anomaly boolean, delivery_delay_days int"
)


@pytest.fixture
def make_gold_silver(spark: Any) -> Callable[..., dict[str, Any]]:
    """Build synthetic Silver DataFrames for Gold signal and stage tests."""

    def _make(orders: list[dict[str, Any]], reviews: list[tuple[Any, ...]] = ()) -> dict[str, Any]:
        o_rows, i_rows = [], []
        for o in orders:
            bought = _GOLD_FIXTURE_END - timedelta(days=o["ago"])
            if "carrier_ago" in o:
                carrier_ago = o["carrier_ago"]
                carrier = (
                    _GOLD_FIXTURE_END - timedelta(days=carrier_ago)
                    if carrier_ago is not None
                    else None
                )
            else:
                carrier = bought + timedelta(days=1)
            done = (
                _GOLD_FIXTURE_END - timedelta(days=o["delivered"])
                if o.get("delivered") is not None
                else None
            )
            sellers = o.get("sellers", ["s1"])
            o_rows.append(
                (
                    o["id"],
                    o["cust"],
                    o.get("state", "SP"),
                    o.get("status", "delivered"),
                    bought,
                    carrier,
                    done,
                    bought + timedelta(days=4),
                    len(sellers),
                    len(set(sellers)),
                    Decimal(100 * len(sellers)),
                    o.get("inst", 1),
                    o.get("pay", "credit_card"),
                    o.get("anomaly", False),
                    3 if o.get("late") else -1,
                )
            )
            i_rows += [(o["id"], k, "p1", s, Decimal(100)) for k, s in enumerate(sellers, 1)]
        return {
            "orders": spark.createDataFrame(o_rows, _GOLD_FIXTURE_ORDER_SCHEMA),
            "order_items": spark.createDataFrame(
                i_rows,
                "order_id string, order_item_id int, product_id string, seller_id string, "
                "price decimal(12,2)",
            ),
            "order_payments": spark.createDataFrame(
                [
                    (o["id"], o.get("pay", "credit_card"), o.get("inst", 1), Decimal(120))
                    for o in orders
                ]
                + [(o["id"], "voucher", 1, Decimal(50)) for o in orders],
                "order_id string, payment_type string, payment_installments int, "
                "payment_value decimal(12,2)",
            ),
            "order_reviews": spark.createDataFrame(
                [
                    (f"r{k}", oid, score, _GOLD_FIXTURE_END - timedelta(days=ago), False)
                    for k, (oid, score, ago) in enumerate(reviews)
                ],
                "review_id string, order_id string, review_score int, review_answer_ts timestamp, "
                "has_review_before_purchase boolean",
            ),
            "products": spark.createDataFrame(
                [("p1", "toys")], "product_id string, product_category_name_en string"
            ),
        }

    return _make

"""Đối chiếu số dòng Bronze và Silver: không được mất hay thừa dòng khi làm sạch."""

from __future__ import annotations

from collections.abc import Mapping
from functools import reduce
from operator import and_
from typing import TYPE_CHECKING

from src.common.db import make_dq_check
from src.pipeline.bronze_ingest import CORRUPT_RECORD_COLUMN
from src.pipeline.silver.config import SilverRunContext, SilverTableStats
from src.pipeline.silver.helpers import clean_nullable_string, normalize_zip

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

SILVER_KEYS: dict[str, tuple[str, ...]] = {
    "customers": ("customer_id",),
    "sellers": ("seller_id",),
    "products": ("product_id",),
    "order_items": ("order_id", "order_item_id"),
    "order_payments": ("order_id", "payment_sequential"),
    "order_reviews": ("review_id", "order_id"),
    "orders": ("order_id",),
}
INTEGER_KEYS = frozenset({"order_item_id", "payment_sequential"})


def expected_silver_rows(spark: SparkSession, ctx: SilverRunContext, table: str) -> int:
    """Đếm lại từ Bronze số khoá khác nhau, độc lập với các bước làm sạch."""
    from pyspark.sql import functions as F

    bronze_table = "geolocation" if table == "dim_geolocation" else table
    df = spark.read.parquet(ctx.bronze_uri(bronze_table))
    if CORRUPT_RECORD_COLUMN in df.columns:
        df = df.where(F.col(CORRUPT_RECORD_COLUMN).isNull())
    if table == "dim_geolocation":
        keys = [normalize_zip("geolocation_zip_code_prefix")[0].alias("k0")]
    else:
        keys = [
            (
                F.expr(f"try_cast({name} AS INT)")
                if name in INTEGER_KEYS
                else clean_nullable_string(name)
            ).alias(f"k{i}")
            for i, name in enumerate(SILVER_KEYS[table])
        ]
    not_null = reduce(and_, [F.col(f"k{i}").isNotNull() for i in range(len(keys))])
    return df.select(*keys).where(not_null).distinct().count()


def check_bronze_rows_accounted(
    spark: SparkSession, ctx: SilverRunContext, tables: Mapping[str, SilverTableStats]
) -> list[dict[str, object]]:
    checks = []
    for table, stats in tables.items():
        expected = expected_silver_rows(spark, ctx, table)
        diff = abs(stats.output_rows - expected)
        checks.append(
            make_dq_check(
                "bronze_rows_accounted",
                f"silver.{table}",
                "P0",
                diff == 0,
                diff,
                f"bronze rows={stats.input_rows}, distinct valid keys={expected}, "
                f"silver rows={stats.output_rows}.",
            )
        )
    return checks

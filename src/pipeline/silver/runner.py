"""Orchestrator for the Silver layer: runs all 8 canonical Silver transforms."""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from src.common.config import Settings, get_settings
from src.common.logging_utils import format_summary_table, generate_run_id, get_logger
from src.pipeline.silver.config import (
    DEFAULT_MAX_RECORDS_PER_FILE,
    DEFAULT_MAX_SHIPPING_LIMIT_DAYS,
    DEFAULT_SPLIT_CART_SECONDS,
    DEFAULT_STABLE_WINDOW_END,
    DEFAULT_STABLE_WINDOW_START,
    QUARANTINE_PREFIX,
    SILVER_MANIFEST_NAME,
    SilverConfig,
    SilverRunReport,
    SilverTableStats,
    resolve_layer_uri,
)
from src.pipeline.silver.dimensions import (
    build_customers,
    build_dim_geolocation,
    build_products,
    build_sellers,
)
from src.pipeline.silver.dq_logging import (
    complete_silver_dq_run,
    fail_silver_dq_run,
    start_silver_dq_run,
    write_manifest,
)
from src.pipeline.silver.facts import (
    build_order_items,
    build_order_payments,
    build_order_reviews,
    build_orders,
    load_orders_typed,
)
from src.pipeline.silver.helpers import table_status_badge

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = get_logger(__name__)


def run_silver(
    spark: SparkSession,
    dataset_version: str | None = None,
    settings: Settings | None = None,
    bronze_base_uri: str | None = None,
    silver_base_uri: str | None = None,
    on_corrupt: str = "quarantine",
    stable_window_start: str = DEFAULT_STABLE_WINDOW_START,
    stable_window_end: str = DEFAULT_STABLE_WINDOW_END,
    split_cart_seconds: int = DEFAULT_SPLIT_CART_SECONDS,
    max_shipping_limit_days: int = DEFAULT_MAX_SHIPPING_LIMIT_DAYS,
    max_records_per_file: int = DEFAULT_MAX_RECORDS_PER_FILE,
    silver_config: SilverConfig | None = None,
    log_dq: bool = False,
    run_id: str | None = None,
) -> SilverRunReport:
    """Transform all 9 Bronze Parquet tables into 8 canonical Silver Parquet tables."""
    silver_cfg = silver_config or SilverConfig(
        on_corrupt=on_corrupt,
        stable_window_start=stable_window_start,
        stable_window_end=stable_window_end,
        split_cart_seconds=split_cart_seconds,
        max_shipping_limit_days=max_shipping_limit_days,
        max_records_per_file=max_records_per_file,
    )

    from pyspark.sql import functions as F

    cfg = settings or get_settings()
    ver = dataset_version or cfg.dataset_version
    resolved_run_id = run_id or generate_run_id("silver")
    processed_at_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    started_at = time.monotonic()

    resolved_bronze_base = (
        bronze_base_uri.rstrip("/") if bronze_base_uri else f"s3a://{cfg.minio_bucket}/bronze/{ver}"
    )
    resolved_silver_base = (
        silver_base_uri.rstrip("/") if silver_base_uri else f"s3a://{cfg.minio_bucket}/silver/{ver}"
    )

    def _bronze(tbl: str) -> str:
        return resolve_layer_uri("bronze", tbl, ver, cfg, base_uri=bronze_base_uri)

    def _silver(tbl: str) -> str:
        return resolve_layer_uri("silver", tbl, ver, cfg, base_uri=silver_base_uri)

    def _quarantine(tbl: str) -> str:
        return f"{resolved_silver_base}/{QUARANTINE_PREFIX}/{tbl}"

    def _null_pk_quarantine(tbl: str) -> str:
        return f"{resolved_silver_base}/{QUARANTINE_PREFIX}/{tbl}_null_pk"

    logger.info(
        "[Silver] Starting run_id=%s version=%s bronze=%s silver=%s on_corrupt=%s max_records=%d",
        resolved_run_id,
        ver,
        resolved_bronze_base,
        resolved_silver_base,
        silver_cfg.on_corrupt,
        silver_cfg.max_records_per_file,
    )

    table_stats: dict[str, SilverTableStats] = {}
    geo_zip_lookup: DataFrame | None = None
    products_id_lookup: DataFrame | None = None
    sellers_id_lookup: DataFrame | None = None
    orders_typed: DataFrame | None = None
    dq_run_started = False

    if log_dq:
        start_silver_dq_run(
            run_id=resolved_run_id,
            dataset_version=ver,
            settings=cfg,
        )
        dq_run_started = True

    try:
        # 1. dim_geolocation (built first so customers & sellers can broadcast-check zip matches).
        geo_uri = _silver("dim_geolocation")
        table_stats["dim_geolocation"] = build_dim_geolocation(
            spark,
            bronze_uri=_bronze("geolocation"),
            quarantine_uri=_quarantine("geolocation"),
            null_pk_quarantine_uri=_null_pk_quarantine("dim_geolocation"),
            output_uri=geo_uri,
            dataset_version=ver,
            run_id=resolved_run_id,
            processed_at_iso=processed_at_iso,
            silver_cfg=silver_cfg,
        )
        geo_zip_lookup = (
            spark.read.parquet(geo_uri)
            .select(F.col("zip_code_prefix").alias("_geo_zip"))
            .filter(F.col("_geo_zip").isNotNull())
            .distinct()
            .cache()
        )

        # 2. customers
        customers_uri = _silver("customers")
        table_stats["customers"] = build_customers(
            spark,
            bronze_uri=_bronze("customers"),
            quarantine_uri=_quarantine("customers"),
            null_pk_quarantine_uri=_null_pk_quarantine("customers"),
            output_uri=customers_uri,
            geo_zip_lookup=geo_zip_lookup,
            dataset_version=ver,
            run_id=resolved_run_id,
            processed_at_iso=processed_at_iso,
            silver_cfg=silver_cfg,
        )

        # 3. sellers
        sellers_uri = _silver("sellers")
        table_stats["sellers"] = build_sellers(
            spark,
            bronze_uri=_bronze("sellers"),
            quarantine_uri=_quarantine("sellers"),
            null_pk_quarantine_uri=_null_pk_quarantine("sellers"),
            output_uri=sellers_uri,
            geo_zip_lookup=geo_zip_lookup,
            dataset_version=ver,
            run_id=resolved_run_id,
            processed_at_iso=processed_at_iso,
            silver_cfg=silver_cfg,
        )
        sellers_id_lookup = (
            spark.read.parquet(sellers_uri)
            .select(F.col("seller_id").alias("_sell_id"))
            .filter(F.col("_sell_id").isNotNull())
            .distinct()
            .cache()
        )

        # 4. products (joins supplemented translation table).
        products_uri = _silver("products")
        table_stats["products"] = build_products(
            spark,
            products_bronze_uri=_bronze("products"),
            products_quarantine_uri=_quarantine("products"),
            products_null_pk_quarantine_uri=_null_pk_quarantine("products"),
            tr_bronze_uri=_bronze("product_category_name_translation"),
            tr_quarantine_uri=_quarantine("product_category_name_translation"),
            output_uri=products_uri,
            dataset_version=ver,
            run_id=resolved_run_id,
            processed_at_iso=processed_at_iso,
            silver_cfg=silver_cfg,
        )
        products_id_lookup = (
            spark.read.parquet(products_uri)
            .select(F.col("product_id").alias("_prod_id"))
            .filter(F.col("_prod_id").isNotNull())
            .distinct()
            .cache()
        )

        # 5. Cache typed orders once for order_items, order_payments, order_reviews, and orders.
        (
            orders_typed,
            orders_input_rows,
            orders_corrupt_rows,
            orders_null_pk_quarantined,
        ) = load_orders_typed(
            spark,
            bronze_uri=_bronze("orders"),
            quarantine_uri=_quarantine("orders"),
            null_pk_quarantine_uri=_null_pk_quarantine("orders"),
            silver_cfg=silver_cfg,
        )
        orders_typed = orders_typed.cache()

        # 6. order_items
        items_uri = _silver("order_items")
        table_stats["order_items"] = build_order_items(
            spark,
            bronze_uri=_bronze("order_items"),
            quarantine_uri=_quarantine("order_items"),
            null_pk_quarantine_uri=_null_pk_quarantine("order_items"),
            output_uri=items_uri,
            orders_typed=orders_typed,
            products_id_lookup=products_id_lookup,
            sellers_id_lookup=sellers_id_lookup,
            dataset_version=ver,
            run_id=resolved_run_id,
            processed_at_iso=processed_at_iso,
            silver_cfg=silver_cfg,
        )

        # 7. order_payments
        payments_uri = _silver("order_payments")
        table_stats["order_payments"] = build_order_payments(
            spark,
            bronze_uri=_bronze("order_payments"),
            quarantine_uri=_quarantine("order_payments"),
            null_pk_quarantine_uri=_null_pk_quarantine("order_payments"),
            output_uri=payments_uri,
            orders_typed=orders_typed,
            dataset_version=ver,
            run_id=resolved_run_id,
            processed_at_iso=processed_at_iso,
            silver_cfg=silver_cfg,
        )

        # 8. order_reviews (kept separate from silver/orders to prevent future leakage).
        table_stats["order_reviews"] = build_order_reviews(
            spark,
            bronze_uri=_bronze("order_reviews"),
            quarantine_uri=_quarantine("order_reviews"),
            null_pk_quarantine_uri=_null_pk_quarantine("order_reviews"),
            output_uri=_silver("order_reviews"),
            orders_typed=orders_typed,
            dataset_version=ver,
            run_id=resolved_run_id,
            processed_at_iso=processed_at_iso,
            silver_cfg=silver_cfg,
        )

        # 9. orders (1:1 customers + pre-aggregated items & payments, no reviews join).
        table_stats["orders"] = build_orders(
            spark,
            orders_typed=orders_typed,
            orders_input_rows=orders_input_rows,
            orders_corrupt_rows=orders_corrupt_rows,
            orders_null_pk_quarantined=orders_null_pk_quarantined,
            customers_silver_uri=customers_uri,
            items_silver_uri=items_uri,
            payments_silver_uri=payments_uri,
            output_uri=_silver("orders"),
            dataset_version=ver,
            run_id=resolved_run_id,
            processed_at_iso=processed_at_iso,
            silver_cfg=silver_cfg,
        )

        total_elapsed = time.monotonic() - started_at
        report = SilverRunReport(
            run_id=resolved_run_id,
            dataset_version=ver,
            bronze_base_uri=resolved_bronze_base,
            silver_base_uri=resolved_silver_base,
            tables=table_stats,
            total_elapsed_s=total_elapsed,
        )
        write_manifest(spark, report, f"{resolved_silver_base}/{SILVER_MANIFEST_NAME}")

        if dq_run_started:
            complete_silver_dq_run(report, settings=cfg)
            dq_run_started = False
    except Exception as exc:
        if dq_run_started:
            fail_silver_dq_run(
                run_id=resolved_run_id,
                error=exc,
                partial_tables=table_stats,
                elapsed_s=time.monotonic() - started_at,
                settings=cfg,
            )
        raise
    finally:
        for df in (geo_zip_lookup, sellers_id_lookup, products_id_lookup, orders_typed):
            if df is not None:
                df.unpersist()

    _log_silver_summary(report)
    return report


def _log_silver_summary(report: SilverRunReport) -> None:
    headers = (
        "Table",
        "Input",
        "Output",
        "Corrupt",
        "NullPK",
        "DupDrop",
        "CastErr",
        "OrphanFK",
        "Flagged",
        "Time",
        "Status",
    )
    rows: list[list[str]] = []
    worst_status = "OK"
    for stats in report.tables.values():
        status = table_status_badge(stats)
        if status == "FAIL":
            worst_status = "FAIL"
        elif status == "WARN" and worst_status != "FAIL":
            worst_status = "WARN"
        rows.append(
            [
                stats.table,
                f"{stats.input_rows:,}",
                f"{stats.output_rows:,}",
                f"{stats.corrupt_rows:,}",
                f"{stats.null_pk_quarantined:,}",
                f"{stats.duplicate_pk_dropped:,}",
                f"{stats.cast_error_rows:,}",
                f"{stats.orphan_fk_rows:,}",
                f"{stats.flagged_rows:,}",
                f"{stats.elapsed_s:.2f}s",
                status,
            ]
        )

    all_stats = list(report.tables.values())
    rows.append(
        [
            "TOTAL",
            f"{sum(s.input_rows for s in all_stats):,}",
            f"{sum(s.output_rows for s in all_stats):,}",
            f"{sum(s.corrupt_rows for s in all_stats):,}",
            f"{sum(s.null_pk_quarantined for s in all_stats):,}",
            f"{sum(s.duplicate_pk_dropped for s in all_stats):,}",
            f"{sum(s.cast_error_rows for s in all_stats):,}",
            f"{sum(s.orphan_fk_rows for s in all_stats):,}",
            f"{sum(s.flagged_rows for s in all_stats):,}",
            f"{report.total_elapsed_s:.2f}s",
            worst_status,
        ]
    )
    summary = format_summary_table(
        title=(
            f"[Silver] Run Summary | run_id={report.run_id} "
            f"| version={report.dataset_version} | status={worst_status}"
        ),
        headers=headers,
        rows=rows,
        right_align={1, 2, 3, 4, 5, 6, 7, 8, 9},
    )
    if worst_status == "FAIL":
        logger.error("\n%s", summary)
    elif worst_status == "WARN":
        logger.warning("\n%s", summary)
    else:
        logger.info("\n%s", summary)

"""Orchestrator for the Silver layer: runs all 8 canonical Silver transforms."""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from src.common.config import Settings, get_settings
from src.common.logging_utils import format_summary_table, generate_run_id, get_logger
from src.common.step_trace import StepTracer
from src.pipeline.silver.config import (
    DEFAULT_MAX_RECORDS_PER_FILE,
    DEFAULT_MAX_SHIPPING_LIMIT_DAYS,
    DEFAULT_STABLE_WINDOW_END,
    DEFAULT_STABLE_WINDOW_START,
    SILVER_MANIFEST_NAME,
    SilverConfig,
    SilverRunContext,
    SilverRunReport,
    SilverTableStats,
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
)
from src.pipeline.silver.facts import (
    build_order_items,
    build_order_payments,
    build_order_reviews,
    build_orders,
    load_orders_typed,
)
from src.pipeline.silver.helpers import load_id_lookup, table_status_badge, write_manifest
from src.pipeline.silver.reconcile import check_bronze_rows_accounted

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
    max_shipping_limit_days: int = DEFAULT_MAX_SHIPPING_LIMIT_DAYS,
    max_records_per_file: int = DEFAULT_MAX_RECORDS_PER_FILE,
    silver_config: SilverConfig | None = None,
    log_dq: bool = False,
    run_id: str | None = None,
    as_of_date: str | None = None,
) -> SilverRunReport:
    """Transform all 9 Bronze Parquet tables into 8 canonical Silver Parquet tables."""
    silver_cfg = silver_config or SilverConfig(
        on_corrupt=on_corrupt,
        stable_window_start=stable_window_start,
        stable_window_end=stable_window_end,
        max_shipping_limit_days=max_shipping_limit_days,
        max_records_per_file=max_records_per_file,
    )
    cfg = settings or get_settings()
    ver = dataset_version or cfg.dataset_version
    resolved_run_id = run_id or generate_run_id("silver")
    processed_at_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    started_at = time.monotonic()

    ctx = SilverRunContext(
        dataset_version=ver,
        run_id=resolved_run_id,
        processed_at_iso=processed_at_iso,
        silver_cfg=silver_cfg,
        settings=cfg,
        bronze_base_uri=bronze_base_uri,
        silver_base_uri=silver_base_uri,
    )

    logger.info(
        "[Silver] Starting run_id=%s version=%s bronze=%s silver=%s on_corrupt=%s max_records=%d",
        ctx.run_id,
        ctx.dataset_version,
        ctx.resolved_bronze_base,
        ctx.resolved_silver_base,
        ctx.silver_cfg.on_corrupt,
        ctx.silver_cfg.max_records_per_file,
    )

    table_stats: dict[str, SilverTableStats] = {}
    geo_zip_lookup: DataFrame | None = None
    products_id_lookup: DataFrame | None = None
    sellers_id_lookup: DataFrame | None = None
    orders_typed: DataFrame | None = None
    row_checks: list[dict[str, object]] = []
    dq_run_started = False

    if log_dq:
        start_silver_dq_run(
            run_id=ctx.run_id,
            dataset_version=ctx.dataset_version,
            settings=cfg,
            as_of_date=as_of_date,
        )
        dq_run_started = True
    tracer = StepTracer(ctx.run_id, cfg, to_database=log_dq)

    try:
        # 1. dim_geolocation (built first so customers & sellers can broadcast-check zip & state).
        from pyspark.sql import functions as F

        with tracer.step("clean", "dim_geolocation") as step:
            table_stats["dim_geolocation"] = build_dim_geolocation(spark, ctx)
            step.rows_out = table_stats["dim_geolocation"].output_rows
        geo_zip_lookup = (
            spark.read.parquet(ctx.silver_uri("dim_geolocation"))
            .select(
                F.col("zip_code_prefix").alias("_geo_zip"),
                F.col("state").alias("_geo_state"),
            )
            .filter(F.col("_geo_zip").isNotNull())
            .dropDuplicates(["_geo_zip"])
            .cache()
        )

        # 2. customers
        with tracer.step("clean", "customers") as step:
            table_stats["customers"] = build_customers(spark, ctx, geo_zip_lookup)
            step.rows_out = table_stats["customers"].output_rows

        # 3. sellers
        with tracer.step("clean", "sellers") as step:
            table_stats["sellers"] = build_sellers(spark, ctx, geo_zip_lookup)
            step.rows_out = table_stats["sellers"].output_rows
        sellers_id_lookup = load_id_lookup(
            spark, ctx.silver_uri("sellers"), "seller_id", "_sell_id"
        )

        # 4. products (joins supplemented translation table).
        with tracer.step("clean", "products") as step:
            table_stats["products"] = build_products(spark, ctx)
            step.rows_out = table_stats["products"].output_rows
        products_id_lookup = load_id_lookup(
            spark, ctx.silver_uri("products"), "product_id", "_prod_id"
        )

        # 5. Cache typed orders once for order_items, order_payments, order_reviews, and orders.
        (
            orders_typed,
            orders_input_rows,
            orders_corrupt_rows,
            orders_null_pk_quarantined,
        ) = load_orders_typed(spark, ctx)
        orders_typed = orders_typed.cache()

        # 6. order_items
        with tracer.step("clean", "order_items") as step:
            table_stats["order_items"] = build_order_items(
                spark, ctx, orders_typed, products_id_lookup, sellers_id_lookup
            )
            step.rows_out = table_stats["order_items"].output_rows

        # 7. order_payments
        with tracer.step("clean", "order_payments") as step:
            table_stats["order_payments"] = build_order_payments(spark, ctx, orders_typed)
            step.rows_out = table_stats["order_payments"].output_rows

        # 8. order_reviews (kept separate from silver/orders to prevent future leakage).
        with tracer.step("clean", "order_reviews") as step:
            table_stats["order_reviews"] = build_order_reviews(spark, ctx, orders_typed)
            step.rows_out = table_stats["order_reviews"].output_rows

        # 9. orders (1:1 customers + pre-aggregated items & payments, no reviews join).
        with tracer.step("clean", "orders") as step:
            table_stats["orders"] = build_orders(
                spark,
                ctx,
                orders_typed=orders_typed,
                orders_input_rows=orders_input_rows,
                orders_corrupt_rows=orders_corrupt_rows,
                orders_null_pk_quarantined=orders_null_pk_quarantined,
            )
            step.rows_out = table_stats["orders"].output_rows

        with tracer.step("clean", "bronze_rows_accounted"):
            row_checks = tracer.record_checks(
                check_bronze_rows_accounted(spark, ctx, table_stats), "clean"
            )
            lost = [
                f"{chk['target_table']} ({chk['details']})"
                for chk in row_checks
                if not chk["passed"]
            ]
            if lost:
                raise ValueError(f"Silver rows do not match Bronze: {'; '.join(lost)}")

        report = SilverRunReport(
            run_id=ctx.run_id,
            dataset_version=ctx.dataset_version,
            bronze_base_uri=ctx.resolved_bronze_base,
            silver_base_uri=ctx.resolved_silver_base,
            tables=table_stats,
            total_elapsed_s=time.monotonic() - started_at,
        )
        write_manifest(spark, report, f"{ctx.resolved_silver_base}/{SILVER_MANIFEST_NAME}")

        if dq_run_started:
            complete_silver_dq_run(report, settings=cfg, extra_checks=row_checks)
            dq_run_started = False
    except BaseException as exc:
        if dq_run_started:
            fail_silver_dq_run(
                run_id=ctx.run_id,
                error=exc,
                partial_tables=table_stats,
                elapsed_s=time.monotonic() - started_at,
                settings=cfg,
                extra_checks=row_checks,
            )
        raise
    finally:
        tracer.close()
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

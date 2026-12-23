"""Silver manifest persistence (MinIO JSON) and PostgreSQL DQ audit logging."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import TYPE_CHECKING

from src.common.config import Settings
from src.common.db import complete_pipeline_run, start_pipeline_run
from src.common.logging_utils import get_logger
from src.pipeline.silver.config import SILVER_TABLES, SilverRunReport, SilverTableStats

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = get_logger(__name__)


def write_manifest(
    spark: SparkSession,
    report: SilverRunReport,
    manifest_uri: str,
) -> None:
    row = (
        report.run_id,
        report.dataset_version,
        report.bronze_base_uri,
        report.silver_base_uri,
        round(report.total_elapsed_s, 3),
        json.dumps(
            {name: stats.to_dict() for name, stats in report.tables.items()},
            ensure_ascii=False,
        ),
    )
    manifest_df = spark.createDataFrame(
        [row],
        schema=[
            "run_id",
            "dataset_version",
            "bronze_base_uri",
            "silver_base_uri",
            "total_elapsed_s",
            "tables_json",
        ],
    )
    manifest_df.coalesce(1).write.mode("overwrite").json(manifest_uri)
    logger.info("[Silver] run_id=%s wrote manifest -> %s", report.run_id, manifest_uri)


def build_silver_dq_checks(stats: SilverTableStats) -> list[dict[str, object]]:
    """Build structured DQ check records for one Silver table."""
    target = f"silver.{stats.table}"
    return [
        {
            "rule_name": "bronze_corrupt_records",
            "target_table": target,
            "severity": "P0",
            "passed": stats.corrupt_rows == 0,
            "failed_row_count": stats.corrupt_rows,
            "details": f"Quarantined {stats.corrupt_rows} corrupt Bronze row(s).",
        },
        {
            "rule_name": "null_primary_key",
            "target_table": target,
            "severity": "P0",
            "passed": stats.null_pk_quarantined == 0,
            "failed_row_count": stats.null_pk_quarantined,
            "details": f"Quarantined {stats.null_pk_quarantined} NULL-PK row(s).",
        },
        {
            "rule_name": "type_cast_errors",
            "target_table": target,
            "severity": "P1",
            "passed": stats.cast_error_rows == 0,
            "failed_row_count": stats.cast_error_rows,
            "details": f"Detected {stats.cast_error_rows} ANSI try_cast error row(s).",
        },
        {
            "rule_name": "orphan_foreign_keys",
            "target_table": target,
            "severity": "P1",
            "passed": stats.orphan_fk_rows == 0,
            "failed_row_count": stats.orphan_fk_rows,
            "details": f"Flagged {stats.orphan_fk_rows} orphan FK row(s).",
        },
        {
            "rule_name": "duplicate_primary_key_dropped",
            "target_table": target,
            "severity": "P2",
            "passed": stats.duplicate_pk_dropped == 0,
            "failed_row_count": stats.duplicate_pk_dropped,
            "details": f"Deduplicated {stats.duplicate_pk_dropped} duplicate PK row(s).",
        },
    ]


def start_silver_dq_run(
    run_id: str,
    dataset_version: str,
    settings: Settings,
    ingest_mode: str = "silver_batch",
) -> None:
    """Record a RUNNING row in `dq.pipeline_runs` before Silver transforms begin."""
    start_pipeline_run(
        run_id=run_id,
        dataset_version=dataset_version,
        ingest_mode=ingest_mode,
        as_of_date=settings.as_of_date,
        settings=settings,
    )


def complete_silver_dq_run(
    report: SilverRunReport,
    settings: Settings,
) -> int:
    """Persist all Silver DQ checks and mark the run SUCCESS in a single transaction."""
    all_checks: list[dict[str, object]] = []
    for stats in report.tables.values():
        all_checks.extend(build_silver_dq_checks(stats))

    orders_cnt = report.tables["orders"].output_rows if "orders" in report.tables else None
    customers_cnt = report.tables["customers"].output_rows if "customers" in report.tables else None
    checks_written = complete_pipeline_run(
        run_id=report.run_id,
        status="SUCCESS",
        checks=all_checks,
        orders_count=orders_cnt,
        customers_count=customers_cnt,
        notes=(
            f"Silver completed in {report.total_elapsed_s:.2f}s "
            f"({len(all_checks)} DQ checks logged)."
        ),
        settings=settings,
    )
    logger.info(
        "[Silver] run_id=%s logged %d DQ check(s) to PostgreSQL.",
        report.run_id,
        checks_written,
    )
    return checks_written


def fail_silver_dq_run(
    run_id: str,
    error: BaseException,
    partial_tables: Mapping[str, SilverTableStats],
    elapsed_s: float,
    settings: Settings,
) -> None:
    """Record FAILED status (and any completed-table checks) without masking the original error."""
    partial_checks: list[dict[str, object]] = []
    for stats in partial_tables.values():
        partial_checks.extend(build_silver_dq_checks(stats))

    orders_cnt = partial_tables["orders"].output_rows if "orders" in partial_tables else None
    customers_cnt = (
        partial_tables["customers"].output_rows if "customers" in partial_tables else None
    )
    note = (
        f"Silver failed after {elapsed_s:.2f}s "
        f"({len(partial_tables)}/{len(SILVER_TABLES)} tables completed): "
        f"{type(error).__name__}: {error}"
    )[:2000]
    try:
        complete_pipeline_run(
            run_id=run_id,
            status="FAILED",
            checks=partial_checks,
            orders_count=orders_cnt,
            customers_count=customers_cnt,
            notes=note,
            settings=settings,
        )
    except Exception as db_exc:
        logger.warning(
            "[Silver] run_id=%s failed to record FAILED DQ status in PostgreSQL: %s",
            run_id,
            db_exc,
        )


def log_silver_dq_to_postgres(
    report: SilverRunReport,
    settings: Settings,
    ingest_mode: str = "silver_batch",
) -> int:
    """Persist Silver run metadata and per-table DQ checks to PostgreSQL `dq.*` tables."""
    start_silver_dq_run(
        run_id=report.run_id,
        dataset_version=report.dataset_version,
        settings=settings,
        ingest_mode=ingest_mode,
    )
    try:
        return complete_silver_dq_run(report, settings=settings)
    except Exception as exc:
        fail_silver_dq_run(
            run_id=report.run_id,
            error=exc,
            partial_tables={},
            elapsed_s=report.total_elapsed_s,
            settings=settings,
        )
        raise

"""PostgreSQL DQ audit logging for the Silver layer."""

from __future__ import annotations

from collections.abc import Mapping

from src.common.config import Settings
from src.common.db import complete_pipeline_run, start_pipeline_run
from src.common.logging_utils import get_logger
from src.pipeline.silver.config import SILVER_TABLES, SilverRunReport, SilverTableStats

logger = get_logger(__name__)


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


def _collect_dq_summary(
    tables: Mapping[str, SilverTableStats],
) -> tuple[list[dict[str, object]], int | None, int | None]:
    checks: list[dict[str, object]] = []
    for stats in tables.values():
        checks.extend(build_silver_dq_checks(stats))
    orders_cnt = tables["orders"].output_rows if "orders" in tables else None
    customers_cnt = tables["customers"].output_rows if "customers" in tables else None
    return checks, orders_cnt, customers_cnt


def start_silver_dq_run(
    run_id: str,
    dataset_version: str,
    settings: Settings,
    ingest_mode: str = "silver_batch",
    as_of_date: str | None = None,
) -> None:
    """Record a RUNNING row in `dq.pipeline_runs` before Silver transforms begin."""
    start_pipeline_run(
        run_id=run_id,
        dataset_version=dataset_version,
        ingest_mode=ingest_mode,
        as_of_date=as_of_date or settings.as_of_date,
        settings=settings,
    )


def complete_silver_dq_run(
    report: SilverRunReport,
    settings: Settings,
) -> int:
    """Persist all Silver DQ checks and mark the run SUCCESS or WARN in a single transaction."""
    all_checks, orders_cnt, customers_cnt = _collect_dq_summary(report.tables)
    p0_failed = sum(1 for c in all_checks if c["severity"] == "P0" and not c["passed"])
    if p0_failed > 0:
        status = "WARN"
        notes = (
            f"Silver completed with {p0_failed} failed P0 quarantine check(s) "
            f"in {report.total_elapsed_s:.2f}s ({len(all_checks)} DQ checks logged)."
        )
    else:
        status = "SUCCESS"
        notes = (
            f"Silver completed in {report.total_elapsed_s:.2f}s "
            f"({len(all_checks)} DQ checks logged)."
        )

    checks_written = complete_pipeline_run(
        run_id=report.run_id,
        status=status,
        checks=all_checks,
        orders_count=orders_cnt,
        customers_count=customers_cnt,
        notes=notes,
        settings=settings,
    )
    if p0_failed > 0:
        logger.warning(
            "[Silver] run_id=%s logged %d DQ check(s) to PostgreSQL (status=WARN, p0_failed=%d).",
            report.run_id,
            checks_written,
            p0_failed,
        )
    else:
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
    partial_checks, orders_cnt, customers_cnt = _collect_dq_summary(partial_tables)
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
    as_of_date: str | None = None,
) -> int:
    """Persist Silver run metadata and per-table DQ checks to PostgreSQL `dq.*` tables."""
    start_silver_dq_run(
        run_id=report.run_id,
        dataset_version=report.dataset_version,
        settings=settings,
        ingest_mode=ingest_mode,
        as_of_date=as_of_date,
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

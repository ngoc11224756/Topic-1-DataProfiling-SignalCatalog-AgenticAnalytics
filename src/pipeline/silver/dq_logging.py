"""PostgreSQL DQ audit logging for the Silver layer."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from src.common.config import Settings
from src.common.db import (
    finalize_dq_run,
    make_dq_check,
    record_dq_failure,
    start_pipeline_run,
)
from src.pipeline.silver.config import SILVER_TABLES, SilverRunReport, SilverTableStats


def build_silver_dq_checks(stats: SilverTableStats) -> list[dict[str, object]]:
    """Build structured DQ check records for one Silver table."""
    target = f"silver.{stats.table}"
    return [
        make_dq_check(
            "bronze_corrupt_records",
            target,
            "P0",
            stats.corrupt_rows == 0,
            stats.corrupt_rows,
            f"Quarantined {stats.corrupt_rows} corrupt Bronze row(s).",
        ),
        make_dq_check(
            "null_primary_key",
            target,
            "P0",
            stats.null_pk_quarantined == 0,
            stats.null_pk_quarantined,
            f"Quarantined {stats.null_pk_quarantined} NULL-PK row(s).",
        ),
        make_dq_check(
            "type_cast_errors",
            target,
            "P1",
            stats.cast_error_rows == 0,
            stats.cast_error_rows,
            f"Detected {stats.cast_error_rows} ANSI try_cast error row(s).",
        ),
        make_dq_check(
            "orphan_foreign_keys",
            target,
            "P1",
            stats.orphan_fk_rows == 0,
            stats.orphan_fk_rows,
            f"Flagged {stats.orphan_fk_rows} orphan FK row(s).",
        ),
        make_dq_check(
            "duplicate_primary_key_dropped",
            target,
            "P2",
            stats.duplicate_pk_dropped == 0,
            stats.duplicate_pk_dropped,
            f"Deduplicated {stats.duplicate_pk_dropped} duplicate PK row(s).",
        ),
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
    extra_checks: Sequence[Mapping[str, object]] = (),
) -> int:
    """Persist all Silver DQ checks and mark the run SUCCESS or WARN in a single transaction."""
    all_checks, orders_cnt, customers_cnt = _collect_dq_summary(report.tables)
    _, checks_written = finalize_dq_run(
        stage="Silver",
        run_id=report.run_id,
        checks=[{**chk, "phase": "clean"} for chk in (*all_checks, *extra_checks)],
        elapsed_s=report.total_elapsed_s,
        settings=settings,
        orders_count=orders_cnt,
        customers_count=customers_cnt,
        warn_on_p0_fail=True,
    )
    return checks_written


def fail_silver_dq_run(
    run_id: str,
    error: BaseException,
    partial_tables: Mapping[str, SilverTableStats],
    elapsed_s: float,
    settings: Settings,
    extra_checks: Sequence[Mapping[str, object]] = (),
) -> None:
    """Record FAILED status (and any completed-table checks) without masking the original error."""
    partial_checks, orders_cnt, customers_cnt = _collect_dq_summary(partial_tables)
    record_dq_failure(
        stage="Silver",
        run_id=run_id,
        error=error,
        elapsed_s=elapsed_s,
        settings=settings,
        checks=[{**chk, "phase": "clean"} for chk in (*partial_checks, *extra_checks)],
        orders_count=orders_cnt,
        customers_count=customers_cnt,
        context_detail=f"{len(partial_tables)}/{len(SILVER_TABLES)} tables completed",
    )

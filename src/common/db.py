"""PostgreSQL helpers: yoyo-migrations runner and DQ/pipeline audit logging."""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, TypeVar
from urllib.parse import quote, urlencode

import psycopg
from psycopg import sql
from yoyo import get_backend, read_migrations

from src.common.config import Settings, get_settings
from src.common.logging_utils import configure_logging, get_logger

logger = get_logger(__name__)
T = TypeVar("T")
_RETRYABLE_PG_ERRORS = (psycopg.OperationalError, psycopg.InterfaceError)


def get_connection(
    settings: Settings | None = None,
    connect_timeout: int = 10,
    *,
    user: str | None = None,
    password: str | None = None,
) -> psycopg.Connection[Any]:
    cfg = settings or get_settings()
    return psycopg.connect(
        **cfg.psycopg_connect_kwargs(
            user=user,
            password=password,
            connect_timeout=connect_timeout,
        )
    )


def run_with_pg_retry(
    fn: Callable[[], T],
    *,
    max_attempts: int = 3,
    base_delay_s: float = 0.5,
) -> T:
    """Run a PostgreSQL operation with exponential backoff on transient connection errors."""
    if max_attempts < 1:
        raise ValueError(f"max_attempts must be >= 1, got {max_attempts}")
    attempt = 1
    while True:
        try:
            return fn()
        except _RETRYABLE_PG_ERRORS as exc:
            if attempt >= max_attempts:
                raise
            delay = base_delay_s * (2 ** (attempt - 1))
            logger.warning(
                "[Postgres] Transient error on attempt %d/%d (%s: %s); retrying in %.2fs.",
                attempt,
                max_attempts,
                type(exc).__name__,
                exc,
                delay,
            )
            time.sleep(delay)
            attempt += 1


def yoyo_database_url(settings: Settings | None = None) -> str:
    cfg = settings or get_settings()
    encoded_user = quote(cfg.postgres_user, safe="")
    encoded_password = quote(cfg.postgres_password, safe="")
    base = (
        f"postgresql+psycopg://{encoded_user}:{encoded_password}"
        f"@{cfg.postgres_host}:{cfg.postgres_port}/{cfg.postgres_db}"
    )
    if cfg.postgres_sslmode:
        return f"{base}?{urlencode({'sslmode': cfg.postgres_sslmode})}"
    return base


def sync_agent_reader_password(settings: Settings | None = None) -> None:
    """Set the read-only role password from `.env` (never stored in SQL migrations)."""
    cfg = settings or get_settings()
    if not cfg.postgres_agent_password:
        logger.warning(
            "[Postgres] POSTGRES_AGENT_PASSWORD is empty; role '%s' has no password "
            "configured and cannot authenticate over TCP.",
            cfg.postgres_agent_user,
        )
        return

    def _op() -> None:
        with get_connection(cfg) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    # ALTER ROLE is a utility statement: it can't take bind params ($1),
                    # so the password is inlined as a safely quoted literal.
                    sql.SQL("ALTER ROLE {} WITH PASSWORD {};").format(
                        sql.Identifier(cfg.postgres_agent_user),
                        sql.Literal(cfg.postgres_agent_password),
                    )
                )
            conn.commit()

    run_with_pg_retry(_op)


def apply_repeatable_views(
    views_dir: Path | None = None,
    settings: Settings | None = None,
) -> list[str]:
    """Execute repeatable SQL view files in ``migrations/views/`` idempotently."""
    cfg = settings or get_settings()
    target_dir = views_dir if views_dir is not None else cfg.migrations_dir / "views"
    if not target_dir.is_dir():
        return []

    sql_files = sorted(
        path for path in target_dir.iterdir() if path.is_file() and path.suffix == ".sql"
    )
    scripts: list[tuple[str, str]] = []
    for path in sql_files:
        sql_text = path.read_text(encoding="utf-8")
        if sql_text.strip():
            scripts.append((path.name, sql_text))
    if not scripts:
        return []

    def _op() -> list[str]:
        with get_connection(cfg) as conn:
            with conn.cursor() as cur:
                for _name, sql_text in scripts:
                    cur.execute(sql_text)
            conn.commit()
        return [name for name, _ in scripts]

    applied = run_with_pg_retry(_op)
    logger.info("[Postgres] Applied repeatable view SQL: %s", ", ".join(applied))
    return applied


def apply_migrations(
    migrations_dir: Path | None = None,
    settings: Settings | None = None,
) -> list[str]:
    """Apply pending SQL migrations in migrations/ and repeatable SQL in migrations/views/."""
    cfg = settings or get_settings()
    mig_dir = migrations_dir or cfg.migrations_dir
    migrations = read_migrations(str(mig_dir))

    def _op() -> list[str]:
        backend = get_backend(yoyo_database_url(cfg))
        with backend.lock():
            to_apply = backend.to_apply(migrations)
            applied_ids = [m.id for m in to_apply]
            if applied_ids:
                backend.apply_migrations(to_apply)
        return applied_ids

    applied_ids = run_with_pg_retry(_op)
    if applied_ids:
        logger.info("[yoyo] Applied migrations: %s", ", ".join(applied_ids))
    else:
        logger.info("[yoyo] PostgreSQL migrations already up to date.")
    apply_repeatable_views(views_dir=mig_dir / "views", settings=cfg)
    sync_agent_reader_password(cfg)
    return applied_ids


def start_pipeline_run(
    run_id: str,
    dataset_version: str,
    ingest_mode: str,
    as_of_date: str,
    settings: Settings | None = None,
) -> None:
    cfg = settings or get_settings()

    def _op() -> None:
        with get_connection(cfg) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO dq.pipeline_runs (
                        run_id, dataset_version, ingest_mode, as_of_date, status
                    ) VALUES (%s, %s, %s, %s, 'RUNNING')
                    ON CONFLICT (run_id) DO NOTHING;
                    """,
                    (run_id, dataset_version, ingest_mode, as_of_date),
                )
            conn.commit()

    run_with_pg_retry(_op)


def make_dq_check(
    rule_name: str,
    target_table: str,
    severity: str,
    passed: bool,
    failed_row_count: int,
    details: str,
) -> dict[str, object]:
    """Build a normalized DQ check dict for `dq.dq_check_results`."""
    return {
        "rule_name": rule_name,
        "target_table": target_table,
        "severity": severity,
        "passed": bool(passed),
        "failed_row_count": int(failed_row_count),
        "details": details,
    }


def _dq_check_rows(
    run_id: str,
    checks: Sequence[Mapping[str, Any]],
) -> list[tuple[Any, ...]]:
    return [
        (
            run_id,
            str(chk["rule_name"]),
            str(chk["target_table"]),
            str(chk["severity"]),
            bool(chk["passed"]),
            int(chk["failed_row_count"]),
            str(chk["details"]),
            chk.get("phase"),
        )
        for chk in checks
    ]


_INSERT_DQ_CHECK_SQL = """
    INSERT INTO dq.dq_check_results (
        run_id, rule_name, target_table, severity,
        passed, failed_row_count, details, phase
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
"""


def complete_pipeline_run(
    run_id: str,
    status: str,
    checks: Sequence[Mapping[str, Any]] = (),
    orders_count: int | None = None,
    customers_count: int | None = None,
    notes: str | None = None,
    settings: Settings | None = None,
) -> int:
    """Persist DQ checks (if any) and finalize `dq.pipeline_runs` in a single transaction."""
    rows = _dq_check_rows(run_id, checks)
    cfg = settings or get_settings()
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)

    def _op() -> int:
        with get_connection(cfg) as conn:
            with conn.cursor() as cur:
                if rows:
                    cur.execute(
                        "DELETE FROM dq.dq_check_results WHERE run_id = %s;",
                        (run_id,),
                    )
                    cur.executemany(_INSERT_DQ_CHECK_SQL, rows)
                cur.execute(
                    """
                    UPDATE dq.pipeline_runs
                    SET finished_at = %s,
                        status = %s,
                        orders_count = %s,
                        customers_count = %s,
                        notes = %s
                    WHERE run_id = %s;
                    """,
                    (now_utc, status, orders_count, customers_count, notes, run_id),
                )
            conn.commit()
        return len(rows)

    return run_with_pg_retry(_op)


def finalize_dq_run(
    *,
    stage: str,
    run_id: str,
    checks: Sequence[Mapping[str, Any]],
    elapsed_s: float,
    settings: Settings,
    orders_count: int | None = None,
    customers_count: int | None = None,
    warn_on_p0_fail: bool = True,
    detail: str | None = None,
) -> tuple[str, int]:
    """Persist DQ checks and finalize a SUCCESS/WARN pipeline run."""
    p0_failed = sum(1 for c in checks if c["severity"] == "P0" and not c["passed"])
    status = "WARN" if (warn_on_p0_fail and p0_failed > 0) else "SUCCESS"
    detail_part = f"{detail}, " if detail else ""
    if status == "WARN":
        notes = (
            f"{stage} completed with {p0_failed} failed P0 check(s) "
            f"in {elapsed_s:.2f}s ({detail_part}{len(checks)} DQ checks logged)."
        )
    else:
        notes = (
            f"{stage} completed in {elapsed_s:.2f}s ({detail_part}{len(checks)} DQ checks logged)."
        )

    checks_written = complete_pipeline_run(
        run_id=run_id,
        status=status,
        checks=checks,
        orders_count=orders_count,
        customers_count=customers_count,
        notes=notes,
        settings=settings,
    )
    if status == "WARN":
        logger.warning(
            "[%s] run_id=%s logged %d DQ check(s) to PostgreSQL (status=WARN, p0_failed=%d).",
            stage,
            run_id,
            checks_written,
            p0_failed,
        )
    else:
        logger.info(
            "[%s] run_id=%s logged %d DQ check(s) to PostgreSQL.",
            stage,
            run_id,
            checks_written,
        )
    return status, checks_written


def record_dq_failure(
    *,
    stage: str,
    run_id: str,
    error: BaseException,
    elapsed_s: float,
    settings: Settings,
    checks: Sequence[Mapping[str, Any]] = (),
    orders_count: int | None = None,
    customers_count: int | None = None,
    context_detail: str | None = None,
) -> None:
    """Record FAILED status (and partial checks) without masking the original error."""
    ctx_part = f" ({context_detail})" if context_detail else ""
    note = f"{stage} failed after {elapsed_s:.2f}s{ctx_part}: {type(error).__name__}: {error}"[
        :2000
    ]
    try:
        complete_pipeline_run(
            run_id=run_id,
            status="FAILED",
            checks=checks,
            orders_count=orders_count,
            customers_count=customers_count,
            notes=note,
            settings=settings,
        )
    except Exception as db_exc:
        logger.warning(
            "[%s] run_id=%s failed to record FAILED DQ status in PostgreSQL: %s",
            stage,
            run_id,
            db_exc,
        )


def mark_stale_runs_failed(
    stale_minutes: int = 180,
    settings: Settings | None = None,
) -> int:
    """Mark RUNNING pipeline runs older than `stale_minutes` as FAILED."""
    if stale_minutes < 1:
        raise ValueError(f"stale_minutes must be >= 1, got {stale_minutes}")
    cfg = settings or get_settings()
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    cutoff = now_utc - timedelta(minutes=stale_minutes)
    note = f"Marked FAILED by stale-run reaper (running > {stale_minutes} min)."

    def _op() -> int:
        with get_connection(cfg) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE dq.pipeline_runs
                    SET finished_at = %s,
                        status = 'FAILED',
                        notes = %s
                    WHERE status = 'RUNNING'
                      AND started_at < %s;
                    """,
                    (now_utc, note, cutoff),
                )
                rowcount = cur.rowcount
                updated = int(rowcount) if rowcount is not None and rowcount >= 0 else 0
            conn.commit()
        return updated

    return run_with_pg_retry(_op)


def main() -> None:
    configure_logging()
    apply_migrations()


if __name__ == "__main__":
    main()

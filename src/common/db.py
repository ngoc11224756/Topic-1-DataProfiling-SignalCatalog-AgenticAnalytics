"""PostgreSQL helpers: yoyo-migrations runner and DQ/pipeline audit logging."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql
from yoyo import get_backend, read_migrations

from src.common.config import Settings, get_settings
from src.common.logging_utils import configure_logging, get_logger

logger = get_logger(__name__)


def get_connection(settings: Settings | None = None) -> psycopg.Connection[Any]:
    cfg = settings or get_settings()
    return psycopg.connect(cfg.psycopg_dsn)


def yoyo_database_url(settings: Settings | None = None) -> str:
    cfg = settings or get_settings()
    return (
        f"postgresql+psycopg://{cfg.postgres_user}:{cfg.postgres_password}"
        f"@{cfg.postgres_host}:{cfg.postgres_port}/{cfg.postgres_db}"
    )


def sync_agent_reader_password(settings: Settings | None = None) -> None:
    """Set the read-only role password from `.env` (never stored in SQL migrations)."""
    cfg = settings or get_settings()
    if not cfg.postgres_agent_password:
        return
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


def apply_migrations(
    migrations_dir: Path | None = None,
    settings: Settings | None = None,
) -> list[str]:
    """Apply pending SQL migrations in migrations/ using yoyo-migrations."""
    cfg = settings or get_settings()
    mig_dir = migrations_dir or cfg.migrations_dir

    backend = get_backend(yoyo_database_url(cfg))
    migrations = read_migrations(str(mig_dir))
    with backend.lock():
        to_apply = backend.to_apply(migrations)
        applied_ids = [m.id for m in to_apply]
        if applied_ids:
            backend.apply_migrations(to_apply)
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
    with get_connection(cfg) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO dq.pipeline_runs (
                    run_id, dataset_version, ingest_mode, as_of_date, status
                ) VALUES (%s, %s, %s, %s, 'RUNNING');
                """,
                (run_id, dataset_version, ingest_mode, as_of_date),
            )
        conn.commit()


def finish_pipeline_run(
    run_id: str,
    status: str,
    orders_count: int | None = None,
    customers_count: int | None = None,
    notes: str | None = None,
    settings: Settings | None = None,
) -> None:
    cfg = settings or get_settings()
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    with get_connection(cfg) as conn:
        with conn.cursor() as cur:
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


def log_dq_check(
    run_id: str,
    rule_name: str,
    target_table: str,
    severity: str,
    passed: bool,
    failed_row_count: int,
    details: str,
    settings: Settings | None = None,
) -> None:
    cfg = settings or get_settings()
    with get_connection(cfg) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO dq.dq_check_results (
                    run_id, rule_name, target_table, severity,
                    passed, failed_row_count, details
                ) VALUES (%s, %s, %s, %s, %s, %s, %s);
                """,
                (
                    run_id,
                    rule_name,
                    target_table,
                    severity,
                    passed,
                    failed_row_count,
                    details,
                ),
            )
        conn.commit()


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
        )
        for chk in checks
    ]


_INSERT_DQ_CHECK_SQL = """
    INSERT INTO dq.dq_check_results (
        run_id, rule_name, target_table, severity,
        passed, failed_row_count, details
    ) VALUES (%s, %s, %s, %s, %s, %s, %s);
"""


def log_dq_checks_batch(
    run_id: str,
    checks: Sequence[Mapping[str, Any]],
    settings: Settings | None = None,
) -> int:
    rows = _dq_check_rows(run_id, checks)
    if not rows:
        return 0
    cfg = settings or get_settings()
    with get_connection(cfg) as conn:
        with conn.cursor() as cur:
            cur.executemany(_INSERT_DQ_CHECK_SQL, rows)
        conn.commit()
    return len(rows)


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
    with get_connection(cfg) as conn:
        with conn.cursor() as cur:
            if rows:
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


def main() -> None:
    configure_logging()
    applied = apply_migrations()
    if applied:
        logger.info("[yoyo] Applied migrations: %s", ", ".join(applied))
    else:
        logger.info("[yoyo] Database is up to date.")


if __name__ == "__main__":
    main()

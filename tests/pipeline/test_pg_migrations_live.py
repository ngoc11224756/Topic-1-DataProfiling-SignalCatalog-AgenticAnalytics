"""Live PostgreSQL integration tests for yoyo migrations and agent_reader guardrails."""

from __future__ import annotations

import os

import psycopg
import pytest

from src.common.config import get_settings
from src.common.db import apply_migrations, get_connection

pytestmark = pytest.mark.skipif(
    os.getenv("PG_LIVE_TEST") != "1",
    reason="Set PG_LIVE_TEST=1 to run live PostgreSQL migration tests.",
)


def test_yoyo_migrations_apply_and_are_idempotent() -> None:
    cfg = get_settings()

    apply_migrations(settings=cfg)
    second_run = apply_migrations(settings=cfg)
    assert second_run == []

    readable_objects = [
        "gold.customer_signals",
        "gold.order_signals",
        "gold.product_signals",
        "gold.seller_signals",
        "gold.snapshot_registry",
        "gold.city_ref",
        "gold.v_customer_actions",
        "gold.v_order_alerts",
        "gold.v_product_actions",
        "gold.v_seller_actions",
    ]
    with get_connection(cfg) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM gold.state_ref;")
            state_count = cur.fetchone()
            assert state_count is not None and state_count[0] == 27

            for obj in readable_objects:
                cur.execute(f"SELECT COUNT(*) FROM {obj};")
                assert cur.fetchone() is not None

            cur.execute("SELECT pg_get_viewdef('gold.v_order_alerts'::regclass);")
            view_def_row = cur.fetchone()
            assert view_def_row is not None
            assert "order_estimated_ts is not null" in view_def_row[0].lower()

            cur.execute("SELECT obj_description('gold.v_order_alerts'::regclass, 'pg_class');")
            view_desc_row = cur.fetchone()
            assert view_desc_row is not None
            assert "gold.order_signals omits order_status" in view_desc_row[0]


def test_agent_reader_privileges_and_guardrails() -> None:
    cfg = get_settings()
    assert cfg.postgres_agent_password, "POSTGRES_AGENT_PASSWORD must be non-empty for live test."

    apply_migrations(settings=cfg)

    with get_connection(cfg) as owner_conn:
        with owner_conn.cursor() as cur:
            cur.execute("CREATE TABLE IF NOT EXISTS staging._ci_probe (id INT);")
        owner_conn.commit()

    readable_objects = [
        "gold.customer_signals",
        "gold.order_signals",
        "gold.product_signals",
        "gold.seller_signals",
        "gold.v_customer_actions",
        "gold.v_order_alerts",
        "gold.v_product_actions",
        "gold.v_seller_actions",
        "gold.snapshot_registry",
        "gold.state_ref",
        "gold.city_ref",
        "dq.pipeline_runs",
        "dq.dq_check_results",
    ]

    try:
        connect_kwargs: dict[str, object] = {
            "host": cfg.postgres_host,
            "port": cfg.postgres_port,
            "dbname": cfg.postgres_db,
            "user": cfg.postgres_agent_user,
            "password": cfg.postgres_agent_password,
        }
        if cfg.postgres_sslmode:
            connect_kwargs["sslmode"] = cfg.postgres_sslmode

        with psycopg.connect(**connect_kwargs) as agent_conn:
            with agent_conn.cursor() as cur:
                cur.execute("SHOW statement_timeout;")
                assert cur.fetchone() == ("10s",)

                cur.execute("SHOW default_transaction_read_only;")
                assert cur.fetchone() == ("on",)

                for obj in readable_objects:
                    cur.execute(f"SELECT COUNT(*) FROM {obj};")
                    assert cur.fetchone() is not None

                with pytest.raises(
                    (
                        psycopg.errors.ReadOnlySqlTransaction,
                        psycopg.errors.InsufficientPrivilege,
                    )
                ):
                    cur.execute(
                        "INSERT INTO gold.customer_signals ("
                        "as_of_date, customer_unique_id, monetary_total, "
                        "customer_sector, installment_preference, customer_status"
                        ") VALUES ('2018-08-31', 'probe', 0, 'other', 'other', 'dormant');"
                    )
                agent_conn.rollback()

                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    cur.execute("SELECT * FROM staging._ci_probe;")
                agent_conn.rollback()
    finally:
        with get_connection(cfg) as owner_conn:
            with owner_conn.cursor() as cur:
                cur.execute("DROP TABLE IF EXISTS staging._ci_probe;")
            owner_conn.commit()

"""Pure-Python unit tests for Gold migrations, atomic PG loading, DQ lifecycle, CLI, and docs."""

from __future__ import annotations

import logging
import re
from collections.abc import Callable
from datetime import date
from decimal import Decimal
from typing import Any

import pytest

from src.common import db, step_trace
from src.common.config import PROJECT_ROOT, Settings
from src.pipeline import gold_signals, run_all
from src.pipeline.gold_signals import GOLD_PRIMARY_KEYS, GOLD_TABLE_COLUMNS, GoldDQResult

GOLD_VIEWS: tuple[str, ...] = (
    "v_customer_actions",
    "v_order_alerts",
    "v_product_actions",
    "v_seller_actions",
)
SNAPSHOT_REGISTRY_COLUMNS: tuple[str, ...] = (
    "as_of_date",
    "dataset_version",
    "run_id",
    "loaded_at",
    "customer_rows",
    "order_rows",
    "product_rows",
    "seller_rows",
    "total_gmv_brl",
)


def _render_sql(stmt: object) -> str:
    if isinstance(stmt, str):
        return stmt
    if hasattr(stmt, "as_string"):
        try:
            return stmt.as_string(None)
        except TypeError:
            pass
    parts = getattr(stmt, "_obj", None)
    if isinstance(parts, str):
        return parts
    if isinstance(parts, (tuple, list)):
        return "".join(_render_sql(part) for part in parts)
    return str(stmt)


def _extract_create_table_columns(sql_text: str, schema: str, table: str) -> tuple[list[str], str]:
    pattern = re.compile(
        rf"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+{re.escape(schema)}\.{re.escape(table)}\s*\(",
        re.IGNORECASE,
    )
    match = pattern.search(sql_text)
    assert match is not None, f"Missing CREATE TABLE for {schema}.{table}"

    depth = 1
    pos = match.end()
    while pos < len(sql_text) and depth > 0:
        ch = sql_text[pos]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        pos += 1
    assert depth == 0, f"Unbalanced parentheses in CREATE TABLE {schema}.{table}"
    body = sql_text[match.end() : pos - 1]

    # Split top-level comma-separated definitions inside the table body.
    items: list[str] = []
    current: list[str] = []
    inner_depth = 0
    for ch in body:
        if ch == "(":
            inner_depth += 1
        elif ch == ")":
            inner_depth -= 1
        if ch == "," and inner_depth == 0:
            items.append("".join(current).strip())
            current = []
        else:
            current.append(ch)
    if current:
        tail = "".join(current).strip()
        if tail:
            items.append(tail)

    cols: list[str] = []
    pk_def = ""
    for item in items:
        upper = item.upper()
        if upper.startswith("PRIMARY KEY"):
            pk_def = item
        elif upper.startswith(("CONSTRAINT ", "UNIQUE ", "CHECK ", "FOREIGN KEY ")):
            continue
        else:
            cols.append(item.split()[0].strip('"'))
    return cols, pk_def


def _find_semicolons_in_single_quotes(sql_text: str) -> list[int]:
    positions: list[int] = []
    in_quote = False
    idx = 0
    while idx < len(sql_text):
        ch = sql_text[idx]
        if ch == "'":
            if in_quote and idx + 1 < len(sql_text) and sql_text[idx + 1] == "'":
                idx += 2
                continue
            in_quote = not in_quote
        elif ch == ";" and in_quote:
            positions.append(idx)
        idx += 1
    return positions


class _FakeWriter:
    def __init__(self, sink: list[str]) -> None:
        self._sink = sink

    def mode(self, mode_name: str) -> _FakeWriter:
        self._sink.append(f"mode:{mode_name}")
        return self

    def parquet(self, uri: str) -> None:
        self._sink.append(f"parquet:{uri}")


class _FakeDataFrame:
    def __init__(self, name: str, events: list[str]) -> None:
        self.name = name
        self._events = events
        self.selected_cols: tuple[str, ...] | None = None
        self.cached = False
        self.unpersisted = False

    def select(self, *cols: str) -> _FakeDataFrame:
        self.selected_cols = cols
        self._events.append(f"select:{self.name}:{','.join(cols)}")
        return self

    def cache(self) -> _FakeDataFrame:
        self.cached = True
        self._events.append(f"cache:{self.name}")
        return self

    def unpersist(self) -> None:
        self.unpersisted = True
        self._events.append(f"unpersist:{self.name}")

    def coalesce(self, num_partitions: int) -> _FakeDataFrame:
        self._events.append(f"coalesce:{self.name}:{num_partitions}")
        return self

    @property
    def write(self) -> _FakeWriter:
        return _FakeWriter(self._events)


def test_004_migration_matches_gold_table_columns() -> None:
    sql_text = (PROJECT_ROOT / "migrations" / "004_gold_signals.sql").read_text(encoding="utf-8")
    assert re.search(r"CREATE\s+SCHEMA\s+IF\s+NOT\s+EXISTS\s+staging\s*;", sql_text, re.IGNORECASE)
    assert not _find_semicolons_in_single_quotes(sql_text)
    added_sql = (PROJECT_ROOT / "migrations" / "006_gold_view_fixes.sql").read_text(
        encoding="utf-8"
    )
    assert not _find_semicolons_in_single_quotes(added_sql)

    for table, expected_cols in GOLD_TABLE_COLUMNS.items():
        cols, pk_def = _extract_create_table_columns(sql_text, "gold", table)
        cols += re.findall(rf"ALTER TABLE gold\.{table} ADD COLUMN IF NOT EXISTS (\w+)", added_sql)
        assert tuple(cols) == expected_cols, f"Column mismatch for gold.{table}"
        entity_key = GOLD_PRIMARY_KEYS[table]
        assert re.search(
            rf"PRIMARY\s+KEY\s*\(\s*as_of_date\s*,\s*{re.escape(entity_key)}\s*\)",
            pk_def,
            re.IGNORECASE,
        )

    grant_lines = [
        line for line in sql_text.splitlines() if line.strip().upper().startswith("GRANT ")
    ]
    assert grant_lines, "Expected GRANT SELECT statement in 004_gold_signals.sql"
    joined_grants = " ".join(grant_lines)
    assert "agent_reader" in joined_grants
    assert "staging" not in joined_grants.lower()
    for table in GOLD_TABLE_COLUMNS:
        assert f"gold.{table}" in joined_grants


def test_005_views_reference_valid_columns_and_grant_agent_reader() -> None:
    sql_text = (PROJECT_ROOT / "migrations" / "005_gold_views.sql").read_text(encoding="utf-8")
    assert not _find_semicolons_in_single_quotes(sql_text)
    assert "staging" not in sql_text.lower()

    for table in GOLD_TABLE_COLUMNS:
        assert re.search(
            rf"COMMENT\s+ON\s+TABLE\s+gold\.{re.escape(table)}\s+IS\b",
            sql_text,
            re.IGNORECASE,
        ), f"Missing COMMENT ON TABLE for gold.{table}"

    for view in GOLD_VIEWS:
        assert re.search(
            rf"CREATE\s+OR\s+REPLACE\s+VIEW\s+gold\.{re.escape(view)}\s+AS\b",
            sql_text,
            re.IGNORECASE,
        ), f"Missing CREATE OR REPLACE VIEW for gold.{view}"
        assert re.search(
            rf"COMMENT\s+ON\s+VIEW\s+gold\.{re.escape(view)}\s+IS\b",
            sql_text,
            re.IGNORECASE,
        ), f"Missing COMMENT ON VIEW for gold.{view}"

    grant_lines = [
        line for line in sql_text.splitlines() if line.strip().upper().startswith("GRANT ")
    ]
    assert grant_lines, "Expected GRANT SELECT statement in 005_gold_views.sql"
    joined_grants = " ".join(grant_lines)
    assert "agent_reader" in joined_grants
    for view in GOLD_VIEWS:
        assert f"gold.{view}" in joined_grants


def test_006_view_fixes_migration_contract() -> None:
    sql_text = (PROJECT_ROOT / "migrations" / "006_gold_view_fixes.sql").read_text(encoding="utf-8")
    assert not _find_semicolons_in_single_quotes(sql_text)
    assert "staging" not in sql_text.lower()

    for view in GOLD_VIEWS:
        assert re.search(
            rf"CREATE\s+OR\s+REPLACE\s+VIEW\s+gold\.{re.escape(view)}\s+AS\b",
            sql_text,
            re.IGNORECASE,
        ), f"Missing CREATE OR REPLACE VIEW for gold.{view}"

    grant_lines = [
        line for line in sql_text.splitlines() if line.strip().upper().startswith("GRANT ")
    ]
    assert grant_lines, "Expected GRANT SELECT statement in 006_gold_view_fixes.sql"
    joined_grants = " ".join(grant_lines)
    assert "agent_reader" in joined_grants
    for view in GOLD_VIEWS:
        assert f"gold.{view}" in joined_grants


def test_repeatable_gold_views_contract() -> None:
    from yoyo import read_migrations

    assert not (PROJECT_ROOT / "migrations" / "008_gold_view_alert_fixes.sql").exists()

    mig_ids = {m.id for m in read_migrations(str(PROJECT_ROOT / "migrations"))}
    assert "gold_views" not in mig_ids
    assert "README" not in mig_ids
    assert "007_gold_hardening" in mig_ids

    sql_text = (PROJECT_ROOT / "migrations" / "views" / "gold_views.sql").read_text(
        encoding="utf-8"
    )
    assert not _find_semicolons_in_single_quotes(sql_text)
    assert "staging" not in sql_text.lower()

    for view in GOLD_VIEWS:
        assert re.search(
            rf"CREATE\s+OR\s+REPLACE\s+VIEW\s+gold\.{re.escape(view)}\s+AS\b",
            sql_text,
            re.IGNORECASE,
        ), f"Missing CREATE OR REPLACE VIEW for gold.{view}"
        assert re.search(
            rf"COMMENT\s+ON\s+VIEW\s+gold\.{re.escape(view)}\s+IS\b",
            sql_text,
            re.IGNORECASE,
        ), f"Missing COMMENT ON VIEW for gold.{view}"

    # Guard against PostgreSQL GREATEST(NULL, 0) returning 0.
    assert re.search(
        r"s\.delivery_state\s*<>\s*'delivered'\s+AND\s+s\.order_estimated_ts\s+IS\s+NOT\s+NULL",
        sql_text,
        re.IGNORECASE,
    )
    # alert_near_promise and alert_high_risk_region must remain non-exclusive diagnostic flags.
    assert not re.search(r"COALESCE\(o\.days_overdue,\s*0\)\s*=\s*0", sql_text, re.IGNORECASE)

    for target_col in (
        "v_customer_actions.suggested_product_id",
        "v_order_alerts.days_overdue",
        "v_order_alerts.alert_near_promise",
        "v_order_alerts.alert_high_risk_region",
        "v_product_actions.action",
        "v_seller_actions.flag_new_low",
    ):
        assert re.search(
            rf"COMMENT\s+ON\s+COLUMN\s+gold\.{re.escape(target_col)}\s+IS\b",
            sql_text,
            re.IGNORECASE,
        ), f"Missing COMMENT ON COLUMN for gold.{target_col}"

    grant_lines = [
        line for line in sql_text.splitlines() if line.strip().upper().startswith("GRANT ")
    ]
    assert grant_lines, "Expected GRANT SELECT statement in migrations/views/gold_views.sql"
    joined_grants = " ".join(grant_lines)
    assert "agent_reader" in joined_grants
    for view in GOLD_VIEWS:
        assert f"gold.{view}" in joined_grants

    readme_text = (PROJECT_ROOT / "migrations" / "README.md").read_text(encoding="utf-8")
    for name in (
        "001_init_schemas.sql",
        "002_dq_tables.sql",
        "003_location_ref.sql",
        "004_gold_signals.sql",
        "005_gold_views.sql",
        "006_gold_view_fixes.sql",
        "007_gold_hardening.sql",
        "views/gold_views.sql",
    ):
        assert name in readme_text, f"Missing {name} in migrations/README.md"


def test_007_hardening_migration_contract() -> None:
    sql_text = (PROJECT_ROOT / "migrations" / "007_gold_hardening.sql").read_text(encoding="utf-8")
    assert not _find_semicolons_in_single_quotes(sql_text)

    expected_alter_roles = (
        r"ALTER\s+ROLE\s+agent_reader\s+SET\s+statement_timeout\s*=\s*'10s'\s*;",
        r"ALTER\s+ROLE\s+agent_reader\s+SET\s+idle_in_transaction_session_timeout\s*=\s*'30s'\s*;",
        r"ALTER\s+ROLE\s+agent_reader\s+SET\s+work_mem\s*=\s*'32MB'\s*;",
        r"ALTER\s+ROLE\s+agent_reader\s+SET\s+default_transaction_read_only\s*=\s*on\s*;",
    )
    for pattern in expected_alter_roles:
        assert re.search(pattern, sql_text, re.IGNORECASE), f"Missing guardrail matching {pattern}"

    cols, pk_def = _extract_create_table_columns(sql_text, "gold", "snapshot_registry")
    assert tuple(cols) == SNAPSHOT_REGISTRY_COLUMNS
    has_inline_pk = re.search(r"as_of_date\s+DATE\s+PRIMARY\s+KEY\b", sql_text, re.IGNORECASE)
    has_table_pk = re.search(r"PRIMARY\s+KEY\s*\(\s*as_of_date\s*\)", pk_def, re.IGNORECASE)
    assert has_inline_pk or has_table_pk, "Missing PRIMARY KEY on gold.snapshot_registry"

    assert re.search(
        r"COMMENT\s+ON\s+TABLE\s+gold\.snapshot_registry\s+IS\b",
        sql_text,
        re.IGNORECASE,
    )
    for col in SNAPSHOT_REGISTRY_COLUMNS:
        assert re.search(
            rf"COMMENT\s+ON\s+COLUMN\s+gold\.snapshot_registry\.{re.escape(col)}\s+IS\b",
            sql_text,
            re.IGNORECASE,
        ), f"Missing COMMENT ON COLUMN for gold.snapshot_registry.{col}"

    grant_lines = [
        line for line in sql_text.splitlines() if line.strip().upper().startswith("GRANT ")
    ]
    assert grant_lines, "Expected GRANT SELECT statement in 007_gold_hardening.sql"
    joined_grants = " ".join(grant_lines)
    assert "agent_reader" in joined_grants
    assert "gold.snapshot_registry" in joined_grants
    assert "staging" not in joined_grants.lower()


def test_load_gold_to_postgres_atomic_transaction_and_rollback(
    monkeypatch: pytest.MonkeyPatch,
    make_settings: Callable[..., Settings],
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = make_settings(dataset_version="kaggle_v1")
    events: list[str] = []
    jdbc_calls: list[dict[str, Any]] = []
    executed: list[tuple[str, tuple[object, ...] | None]] = []
    executed_by_conn: list[list[tuple[str, tuple[object, ...] | None]]] = []
    ops: list[str] = []
    state: dict[str, Any] = {
        "commits": 0,
        "connections": 0,
        "fail_on_insert": 0,
        "insert_seen": 0,
        "fail_on_jdbc": 0,
        "jdbc_seen": 0,
        "fail_analyze": False,
        "exited": [],
        "autocommit_flags": [],
    }

    row_counts = {
        "customer_signals": 12,
        "order_signals": 25,
        "product_signals": 8,
        "seller_signals": 4,
    }

    class _FakeCursor:
        def __init__(self, conn_log: list[tuple[str, tuple[object, ...] | None]]) -> None:
            self.rowcount = 0
            self._fetchone_value: tuple[object, ...] | None = None
            self._conn_log = conn_log

        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def execute(self, query: object, params: tuple[object, ...] | None = None) -> None:
            rendered = _render_sql(query)
            executed.append((rendered, params))
            self._conn_log.append((rendered, params))
            stripped = rendered.lstrip()
            if stripped.startswith("ANALYZE "):
                ops.append("analyze")
                if state["fail_analyze"]:
                    raise RuntimeError("analyze blocked")
                self.rowcount = 0
            elif stripped.startswith("INSERT INTO gold.") and "snapshot_registry" not in stripped:
                state["insert_seen"] += 1
                if state["fail_on_insert"] and state["insert_seen"] == state["fail_on_insert"]:
                    raise RuntimeError("check constraint failed on table #2")
                for tbl, cnt in row_counts.items():
                    if f'gold."{tbl}"' in stripped or f"gold.{tbl}" in stripped:
                        self.rowcount = cnt
                        break
            elif "SELECT COALESCE(SUM(monetary_total), 0)" in stripped:
                self._fetchone_value = (Decimal("9876.54"),)
                self.rowcount = 1
            else:
                self.rowcount = 0

        def fetchone(self) -> tuple[object, ...] | None:
            return self._fetchone_value

    class _FakeConn:
        def __init__(self, conn_log: list[tuple[str, tuple[object, ...] | None]]) -> None:
            self.autocommit = False
            self._conn_log = conn_log

        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
            state["exited"].append(exc_type)
            state["autocommit_flags"].append(self.autocommit)

        def cursor(self) -> _FakeCursor:
            return _FakeCursor(self._conn_log)

        def commit(self) -> None:
            state["commits"] += 1
            ops.append("commit")

    def _fake_write_pg(
        df: _FakeDataFrame,
        table: str,
        mode: str = "overwrite",
        truncate: bool = True,
        settings: Settings | None = None,
    ) -> None:
        state["jdbc_seen"] += 1
        jdbc_calls.append(
            {
                "df": df,
                "table": table,
                "mode": mode,
                "truncate": truncate,
                "settings": settings,
            }
        )
        if state["fail_on_jdbc"] and state["jdbc_seen"] == state["fail_on_jdbc"]:
            raise RuntimeError(f"jdbc write failed on table #{state['jdbc_seen']}")

    def _fake_get_connection(_: Settings | None = None) -> _FakeConn:
        state["connections"] += 1
        conn_log: list[tuple[str, tuple[object, ...] | None]] = []
        executed_by_conn.append(conn_log)
        return _FakeConn(conn_log)

    monkeypatch.setattr(gold_signals, "write_pg", _fake_write_pg)
    monkeypatch.setattr(gold_signals, "get_connection", _fake_get_connection)

    frames = {table: _FakeDataFrame(table, events) for table in GOLD_TABLE_COLUMNS}

    with pytest.raises(ValueError, match="Missing Gold DataFrame"):
        gold_signals.load_gold_to_postgres(
            {k: v for k, v in frames.items() if k != "seller_signals"},
            "2018-08-31",
            settings=cfg,
        )

    # Case 1: Explicit run_id + total_gmv_brl -> run-scoped staging, advisory lock, upsert, ANALYZE.
    run_id = "gold_20261229T120000Z_ab12cd34"
    expected_suffix = "120000z_ab12cd34"
    loaded = gold_signals.load_gold_to_postgres(
        frames,
        "2018-08-31",
        settings=cfg,
        run_id=run_id,
        dataset_version="kaggle_v1",
        total_gmv_brl=Decimal("12345.67"),
        expected_counts=row_counts,
    )
    assert loaded == row_counts
    assert len(jdbc_calls) == 4
    for call, (table, cols) in zip(jdbc_calls, GOLD_TABLE_COLUMNS.items(), strict=True):
        expected_staging = f"{table}__{expected_suffix}"
        assert len(expected_staging) <= 63
        assert call["table"] == f"staging.{expected_staging}"
        assert call["mode"] == "overwrite"
        assert call["truncate"] is False
        assert call["df"].selected_cols == cols

    assert state["connections"] == 2
    assert state["commits"] == 1
    assert state["exited"] == [None, None]
    assert state["autocommit_flags"] == [False, True]
    assert ops[0] == "commit"
    assert ops[1:] == ["analyze"] * 5

    # Lock (1) + 4*(DELETE, INSERT, DROP) (12) + snapshot_registry UPSERT (1) + 5 ANALYZE (5) = 19.
    assert len(executed) == 19
    lock_sql, lock_params = executed[0]
    assert "pg_advisory_xact_lock" in lock_sql
    assert lock_params == ("olist_gold_signals_swap",)

    for idx, table in enumerate(GOLD_TABLE_COLUMNS):
        expected_staging = f"{table}__{expected_suffix}"
        del_sql, del_params = executed[1 + idx * 3]
        ins_sql, ins_params = executed[2 + idx * 3]
        drop_sql, drop_params = executed[3 + idx * 3]
        assert "DELETE FROM gold." in del_sql and table in del_sql
        assert del_params == (date(2018, 8, 31),)
        assert "INSERT INTO gold." in ins_sql and "staging." in ins_sql
        assert expected_staging in ins_sql
        assert ins_params is None
        assert "DROP TABLE IF EXISTS staging." in drop_sql and expected_staging in drop_sql
        assert drop_params is None

    upsert_sql, upsert_params = executed[13]
    assert "INSERT INTO gold.snapshot_registry" in upsert_sql
    assert "ON CONFLICT (as_of_date) DO UPDATE" in upsert_sql
    assert upsert_params == (
        date(2018, 8, 31),
        "kaggle_v1",
        run_id,
        12,
        25,
        8,
        4,
        Decimal("12345.67"),
    )

    analyze_sqls = [stmt for stmt, _ in executed[14:]]
    for expected_tbl in (*GOLD_TABLE_COLUMNS, "snapshot_registry"):
        assert any("ANALYZE gold." in stmt and expected_tbl in stmt for stmt in analyze_sqls)

    # Case 2: total_gmv_brl=None queries SUM(monetary_total); ANALYZE error stays non-fatal.
    jdbc_calls.clear()
    executed.clear()
    executed_by_conn.clear()
    ops.clear()
    state.update(
        {
            "commits": 0,
            "connections": 0,
            "fail_on_insert": 0,
            "insert_seen": 0,
            "fail_on_jdbc": 0,
            "jdbc_seen": 0,
            "fail_analyze": True,
            "exited": [],
            "autocommit_flags": [],
        }
    )
    with caplog.at_level(logging.WARNING):
        loaded_fallback = gold_signals.load_gold_to_postgres(frames, "2018-08-31", settings=cfg)
    assert loaded_fallback == row_counts
    assert state["commits"] == 1
    assert state["connections"] == 2
    first_staging = jdbc_calls[0]["table"].split(".", 1)[1]
    fallback_suffix = first_staging.split("__", 1)[1]
    assert len(first_staging) <= 63
    sum_sql, sum_params = executed[13]
    assert "SELECT COALESCE(SUM(monetary_total), 0)" in sum_sql
    assert sum_params == (date(2018, 8, 31),)
    upsert_sql_fb, upsert_params_fb = executed[14]
    assert "INSERT INTO gold.snapshot_registry" in upsert_sql_fb
    assert upsert_params_fb == (
        date(2018, 8, 31),
        "kaggle_v1",
        f"manual_{fallback_suffix}",
        12,
        25,
        8,
        4,
        Decimal("9876.54"),
    )
    assert any("analyze blocked" in rec.getMessage() for rec in caplog.records)

    # Case 3: Error on table #2 aborts without commit/ANALYZE and drops all 4 staging tables.
    jdbc_calls.clear()
    executed.clear()
    executed_by_conn.clear()
    ops.clear()
    state.update(
        {
            "commits": 0,
            "connections": 0,
            "fail_on_insert": 2,
            "insert_seen": 0,
            "fail_on_jdbc": 0,
            "jdbc_seen": 0,
            "fail_analyze": False,
            "exited": [],
            "autocommit_flags": [],
        }
    )
    with pytest.raises(RuntimeError, match="table #2"):
        gold_signals.load_gold_to_postgres(
            frames,
            "2018-08-31",
            settings=cfg,
            run_id=run_id,
        )
    assert state["connections"] == 2
    assert state["commits"] == 0
    assert state["exited"] == [RuntimeError, None]
    assert state["autocommit_flags"] == [False, True]
    assert "analyze" not in ops
    cleanup_sqls_3 = [stmt for stmt, _ in executed_by_conn[1]]
    assert len(cleanup_sqls_3) == 4
    for stmt, table in zip(cleanup_sqls_3, GOLD_TABLE_COLUMNS, strict=True):
        assert "DROP TABLE IF EXISTS staging." in stmt
        assert f"{table}__{expected_suffix}" in stmt

    # Case 4: Mid-JDBC failure on table #2 drops staging tables #1 and #2 only.
    jdbc_calls.clear()
    executed.clear()
    executed_by_conn.clear()
    ops.clear()
    state.update(
        {
            "commits": 0,
            "connections": 0,
            "fail_on_insert": 0,
            "insert_seen": 0,
            "fail_on_jdbc": 2,
            "jdbc_seen": 0,
            "fail_analyze": False,
            "exited": [],
            "autocommit_flags": [],
        }
    )
    with pytest.raises(RuntimeError, match="jdbc write failed on table #2"):
        gold_signals.load_gold_to_postgres(
            frames,
            "2018-08-31",
            settings=cfg,
            run_id=run_id,
        )
    assert state["connections"] == 1
    assert state["commits"] == 0
    assert state["exited"] == [None]
    assert state["autocommit_flags"] == [True]
    assert "analyze" not in ops
    cleanup_sqls_4 = [stmt for stmt, _ in executed_by_conn[0]]
    assert len(cleanup_sqls_4) == 2
    for stmt, table in zip(cleanup_sqls_4, ("customer_signals", "order_signals"), strict=True):
        assert "DROP TABLE IF EXISTS staging." in stmt
        assert f"{table}__{expected_suffix}" in stmt

    # Case 5: expected_counts mismatch raises before snapshot_registry upsert/commit and cleans up.
    jdbc_calls.clear()
    executed.clear()
    executed_by_conn.clear()
    ops.clear()
    state.update(
        {
            "commits": 0,
            "connections": 0,
            "fail_on_insert": 0,
            "insert_seen": 0,
            "fail_on_jdbc": 0,
            "jdbc_seen": 0,
            "fail_analyze": False,
            "exited": [],
            "autocommit_flags": [],
        }
    )
    with pytest.raises(RuntimeError, match="PostgreSQL row count mismatch"):
        gold_signals.load_gold_to_postgres(
            frames,
            "2018-08-31",
            settings=cfg,
            run_id=run_id,
            expected_counts={**row_counts, "customer_signals": 99},
        )
    assert state["connections"] == 2
    assert state["commits"] == 0
    assert state["exited"] == [RuntimeError, None]
    assert state["autocommit_flags"] == [False, True]
    assert "analyze" not in ops
    assert not any("INSERT INTO gold.snapshot_registry" in stmt for stmt, _ in executed_by_conn[0])
    cleanup_sqls_5 = [stmt for stmt, _ in executed_by_conn[1]]
    assert len(cleanup_sqls_5) == 4
    for stmt, table in zip(cleanup_sqls_5, GOLD_TABLE_COLUMNS, strict=True):
        assert "DROP TABLE IF EXISTS staging." in stmt
        assert f"{table}__{expected_suffix}" in stmt


def test_gold_dq_lifecycle_success_and_failure(
    monkeypatch: pytest.MonkeyPatch,
    make_settings: Callable[..., Settings],
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = make_settings(dataset_version="kaggle_v1")
    events: list[str] = []
    starts: list[dict[str, Any]] = []
    completions: list[dict[str, Any]] = []
    pg_loads: list[dict[str, Any]] = []

    class _FakeReader:
        def parquet(self, uri: str) -> _FakeDataFrame:
            events.append(f"read:{uri}")
            return _FakeDataFrame(uri.rsplit("/", 1)[-1], events)

    class _FakeSpark:
        read = _FakeReader()

    fake_frames: dict[str, _FakeDataFrame] = {}
    fake_base_frames: list[_FakeDataFrame] = []

    def _fake_build_with_base(
        _: object,
        __: object,
        ___: str,
        *,
        cache_base: bool = False,
        **_kw: Any,
    ) -> tuple[dict[str, _FakeDataFrame], list[_FakeDataFrame]]:
        assert cache_base is True
        fake_frames.clear()
        fake_base_frames.clear()
        for table in GOLD_TABLE_COLUMNS:
            fake_frames[table] = _FakeDataFrame(table, events)
        base_df = _FakeDataFrame("g_orders", events)
        fake_base_frames.append(base_df)
        return dict(fake_frames), list(fake_base_frames)

    good_counts = {
        "customer_signals": 10,
        "order_signals": 20,
        "product_signals": 5,
        "seller_signals": 3,
    }
    good_checks = [
        {
            "rule_name": "non_empty_table",
            "target_table": f"gold.{table}",
            "severity": "P0",
            "passed": True,
            "failed_row_count": 0,
            "details": "ok",
        }
        for table in GOLD_TABLE_COLUMNS
    ] + [
        {
            "rule_name": "monetary_reconcile_silver",
            "target_table": "gold.customer_signals",
            "severity": "P0",
            "passed": True,
            "failed_row_count": 0,
            "details": "gold=1234.50, silver=1234.50, diff=0.00.",
        },
        {
            "rule_name": "unknown_sector_share",
            "target_table": "gold.customer_signals",
            "severity": "P1",
            "passed": True,
            "failed_row_count": 1,
            "details": "1/10 (10.00%) customer(s) have customer_sector='unknown'.",
        },
    ]

    def _fake_load_pg(
        _tables: Any,
        as_of: str,
        settings: Settings | None = None,
        **kw: Any,
    ) -> dict[str, int]:
        events.append("pg_load")
        pg_loads.append({"as_of": as_of, "settings": settings, **kw})
        return dict(good_counts)

    def _no_database(_: Settings) -> None:
        raise ConnectionError("no database in this test")

    monkeypatch.setattr(step_trace, "get_connection", _no_database)
    monkeypatch.setattr(gold_signals, "check_input", lambda _df, _table: (1, []))
    monkeypatch.setattr(gold_signals, "check_input_money", lambda _silver: [])
    monkeypatch.setattr(gold_signals, "compare_snapshot", lambda *_: [])
    monkeypatch.setattr(gold_signals, "_build_gold_signals_with_base", _fake_build_with_base)
    monkeypatch.setattr(
        gold_signals,
        "evaluate_gold_dq",
        lambda _s, _t: GoldDQResult(
            counts=good_counts,
            checks=good_checks,
            total_gmv_brl=Decimal("1234.50"),
        ),
    )
    monkeypatch.setattr(gold_signals, "load_gold_to_postgres", _fake_load_pg)
    monkeypatch.setattr(gold_signals, "start_pipeline_run", lambda **kw: starts.append(kw))
    monkeypatch.setattr(
        db,
        "complete_pipeline_run",
        lambda **kw: completions.append(kw) or len(kw.get("checks", ())),
    )

    with caplog.at_level(logging.INFO):
        result = gold_signals.run_gold_signals(
            _FakeSpark(),  # type: ignore[arg-type]
            dataset_version="kaggle_v1",
            as_of_date="2018-08-31",
            settings=cfg,
            run_id="gold_ok_01",
        )
    assert result == good_counts
    assert len(starts) == 1
    assert starts[0]["run_id"] == "gold_ok_01"
    assert starts[0]["ingest_mode"] == "gold_batch"
    assert starts[0]["as_of_date"] == "2018-08-31"
    assert len(pg_loads) == 1
    assert pg_loads[0]["as_of"] == "2018-08-31"
    assert pg_loads[0]["run_id"] == "gold_ok_01"
    assert pg_loads[0]["dataset_version"] == "kaggle_v1"
    assert pg_loads[0]["total_gmv_brl"] == Decimal("1234.50")
    assert pg_loads[0]["expected_counts"] == good_counts
    assert len(completions) == 1
    assert completions[0]["status"] == "SUCCESS"
    assert completions[0]["orders_count"] == 20
    assert completions[0]["customers_count"] == 10
    assert completions[0]["checks"] == [{**chk, "phase": "merge"} for chk in good_checks]
    assert all(df.unpersisted for df in fake_frames.values())
    assert all(df.unpersisted for df in fake_base_frames)
    assert any(
        ev == "parquet:s3a://olist-lake/gold/kaggle_v1/customer_signals/as_of=2018-08-31"
        for ev in events
    )
    pg_idx = events.index("pg_load")
    parquet_indices = [idx for idx, ev in enumerate(events) if ev.startswith("parquet:")]
    assert parquet_indices and pg_idx < min(parquet_indices)
    assert any("P1 info:" in rec.getMessage() for rec in caplog.records)

    # PG load failure must skip MinIO Parquet writes, mark FAILED, and unpersist.
    events.clear()
    starts.clear()
    completions.clear()
    pg_loads.clear()

    def _pg_boom(_tables: Any, _as_of: str, **_kw: Any) -> dict[str, int]:
        raise RuntimeError("pg constraint violation")

    monkeypatch.setattr(gold_signals, "load_gold_to_postgres", _pg_boom)
    with pytest.raises(RuntimeError, match="pg constraint violation"):
        gold_signals.run_gold_signals(
            _FakeSpark(),  # type: ignore[arg-type]
            dataset_version="kaggle_v1",
            as_of_date="2018-08-31",
            settings=cfg,
            run_id="gold_pg_fail_01",
        )
    assert not any(ev.startswith("parquet:") for ev in events)
    assert len(completions) == 1
    assert completions[0]["status"] == "FAILED"
    assert all(df.unpersisted for df in fake_frames.values())
    assert all(df.unpersisted for df in fake_base_frames)

    # post_pg_load failure must mark gold_run_id as FAILED and unpersist cached frames.
    events.clear()
    starts.clear()
    completions.clear()
    monkeypatch.setattr(gold_signals, "load_gold_to_postgres", _fake_load_pg)

    def _post_load_boom() -> None:
        events.append("post_pg_load")
        raise RuntimeError("city_ref refresh failed")

    with pytest.raises(RuntimeError, match="city_ref refresh failed"):
        gold_signals.run_gold_signals(
            _FakeSpark(),  # type: ignore[arg-type]
            dataset_version="kaggle_v1",
            as_of_date="2018-08-31",
            settings=cfg,
            run_id="gold_post_pg_fail_01",
            post_pg_load=_post_load_boom,
        )
    assert "post_pg_load" in events
    assert len(completions) == 1
    assert completions[0]["status"] == "FAILED"
    assert "city_ref refresh failed" in completions[0]["notes"]
    assert all(df.unpersisted for df in fake_frames.values())
    assert all(df.unpersisted for df in fake_base_frames)

    # KeyboardInterrupt during DQ must record FAILED and re-raise KeyboardInterrupt.
    events.clear()
    starts.clear()
    completions.clear()
    monkeypatch.setattr(gold_signals, "load_gold_to_postgres", _fake_load_pg)

    def _interrupt(_s: Any, _t: Any) -> GoldDQResult:
        raise KeyboardInterrupt("user cancel")

    monkeypatch.setattr(gold_signals, "evaluate_gold_dq", _interrupt)
    with pytest.raises(KeyboardInterrupt, match="user cancel"):
        gold_signals.run_gold_signals(
            _FakeSpark(),  # type: ignore[arg-type]
            dataset_version="kaggle_v1",
            as_of_date="2018-08-31",
            settings=cfg,
            run_id="gold_sigint_01",
        )
    assert not any(ev.startswith("parquet:") for ev in events)
    assert len(completions) == 1
    assert completions[0]["status"] == "FAILED"
    assert all(df.unpersisted for df in fake_frames.values())
    assert all(df.unpersisted for df in fake_base_frames)

    # P0 failure must record FAILED with failed check details, skip Parquet/PG load, and unpersist.
    events.clear()
    starts.clear()
    completions.clear()
    pg_loads.clear()
    bad_checks = [
        {
            "rule_name": "monetary_reconcile_silver",
            "target_table": "gold.customer_signals",
            "severity": "P0",
            "passed": False,
            "failed_row_count": 1,
            "details": "gold=99, silver=100, diff=-1",
        }
    ]
    monkeypatch.setattr(
        gold_signals,
        "evaluate_gold_dq",
        lambda _s, _t: GoldDQResult(
            counts=good_counts,
            checks=bad_checks,
            total_gmv_brl=Decimal("99"),
        ),
    )

    with pytest.raises(ValueError, match="monetary_reconcile_silver"):
        gold_signals.run_gold_signals(
            _FakeSpark(),  # type: ignore[arg-type]
            dataset_version="kaggle_v1",
            as_of_date="2018-08-31",
            settings=cfg,
            run_id="gold_fail_01",
        )
    assert pg_loads == []
    assert not any(ev.startswith("parquet:") for ev in events)
    assert len(completions) == 1
    assert completions[0]["status"] == "FAILED"
    assert completions[0]["checks"] == [{**chk, "phase": "merge"} for chk in bad_checks]
    assert all(df.unpersisted for df in fake_frames.values())
    assert all(df.unpersisted for df in fake_base_frames)

    # If recording FAILED in PostgreSQL also crashes, the original ValueError must still propagate.
    def _boom(**_: Any) -> int:
        raise RuntimeError("pg unavailable")

    monkeypatch.setattr(db, "complete_pipeline_run", _boom)
    with caplog.at_level(logging.WARNING):
        with pytest.raises(ValueError, match="monetary_reconcile_silver"):
            gold_signals.run_gold_signals(
                _FakeSpark(),  # type: ignore[arg-type]
                dataset_version="kaggle_v1",
                as_of_date="2018-08-31",
                settings=cfg,
                run_id="gold_fail_02",
            )
    assert any("pg unavailable" in rec.getMessage() for rec in caplog.records)


def test_trial_dataset_cannot_overwrite_serving_gold(
    monkeypatch: pytest.MonkeyPatch,
    make_settings: Callable[..., Settings],
) -> None:
    cfg = make_settings(dataset_version="kaggle_v1")
    monkeypatch.setattr(run_all, "get_settings", lambda: cfg)
    monkeypatch.setattr(gold_signals, "get_settings", lambda: cfg)

    with pytest.raises(ValueError, match="--skip-pg-load"):
        gold_signals.run_gold_signals(
            object(),  # type: ignore[arg-type]
            dataset_version="eval_injected_v1",
            as_of_date="2018-08-31",
            settings=cfg,
        )
    for argv in (
        ["--stage", "gold", "--dataset-version", "sample_v1"],
        ["--stage", "silver-gold", "--dataset-version", "eval_injected_v1"],
        ["--stage", "all", "--sample"],
    ):
        with pytest.raises(ValueError, match="--skip-pg-load"):
            run_all.main(argv)

    # Direct gold_signals.main() must fail fast before migrations or Spark startup.
    called: list[str] = []
    monkeypatch.setattr(gold_signals, "apply_migrations", lambda **_: called.append("migrate"))
    monkeypatch.setattr(gold_signals, "get_spark", lambda *_a, **_kw: called.append("spark"))
    with pytest.raises(ValueError, match="--skip-pg-load"):
        gold_signals.main(["--dataset-version", "eval_injected_v1"])
    assert called == []

    # Passing --skip-pg-load is allowed for trial datasets.
    gold_runs: list[dict[str, Any]] = []

    class _DummySpark:
        def stop(self) -> None:
            called.append("stop")

    monkeypatch.setattr(gold_signals, "get_spark", lambda *_a, **_kw: _DummySpark())
    monkeypatch.setattr(
        gold_signals,
        "run_gold_signals",
        lambda *_a, **kw: gold_runs.append(kw) or {},
    )
    gold_signals.main(["--dataset-version", "eval_injected_v1", "--skip-pg-load", "--skip-dq-log"])
    assert len(gold_runs) == 1
    assert gold_runs[0]["load_pg"] is False
    assert gold_runs[0]["dataset_version"] == "eval_injected_v1"
    assert called == ["stop"]


def test_run_all_and_gold_cli_parse_args(
    monkeypatch: pytest.MonkeyPatch,
    make_settings: Callable[..., Settings],
) -> None:
    cfg = make_settings(dataset_version="kaggle_v1")
    monkeypatch.setattr(run_all, "get_settings", lambda: cfg)

    gold_args = run_all.parse_args(
        ["--stage", "gold", "--as-of-date", "2018-08-31", "--skip-pg-load"]
    )
    assert gold_args.stage == "gold"
    assert gold_args.as_of_date == "2018-08-31"
    assert gold_args.skip_pg_load is True

    sg_args = run_all.parse_args(["--stage", "silver-gold"])
    assert sg_args.stage == "silver-gold"
    assert sg_args.as_of_date is None
    assert sg_args.skip_pg_load is False

    all_args = run_all.parse_args(["--stage", "all"])
    assert all_args.stage == "all"

    with pytest.raises(ValueError, match="--mode stream is only supported with --stage bronze"):
        run_all.main(["--mode", "stream", "--stage", "gold"])

    cli_defaults = gold_signals.parse_args([])
    assert cli_defaults.dataset_version is None
    assert cli_defaults.as_of_date is None
    assert cli_defaults.skip_pg_load is False
    assert cli_defaults.skip_dq_log is False
    assert cli_defaults.skip_migrate is False

    cli_flags = gold_signals.parse_args(
        [
            "--dataset-version",
            "kaggle_v1",
            "--as-of-date",
            "2018-07-31",
            "--skip-pg-load",
            "--skip-dq-log",
            "--skip-migrate",
        ]
    )
    assert cli_flags.dataset_version == "kaggle_v1"
    assert cli_flags.as_of_date == "2018-07-31"
    assert cli_flags.skip_pg_load is True
    assert cli_flags.skip_dq_log is True
    assert cli_flags.skip_migrate is True


def test_gold_data_dictionary_covers_contract() -> None:
    doc_text = (PROJECT_ROOT / "docs" / "m2" / "gold_data_dictionary.md").read_text(
        encoding="utf-8"
    )
    for table, cols in GOLD_TABLE_COLUMNS.items():
        assert f"gold.{table}" in doc_text, f"Missing table gold.{table} in data dictionary"
        for col in cols:
            assert f"`{col}`" in doc_text, (
                f"Missing column `{col}` (from gold.{table}) in data dictionary"
            )
    for view in GOLD_VIEWS:
        assert f"gold.{view}" in doc_text, f"Missing view gold.{view} in data dictionary"

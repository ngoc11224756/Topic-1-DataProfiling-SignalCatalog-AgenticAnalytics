"""Pure-Python unit tests for Gold migrations, atomic PG loading, DQ lifecycle, CLI, and docs."""

from __future__ import annotations

import logging
import re
from collections.abc import Callable
from datetime import date
from typing import Any

import pytest

from src.common.config import PROJECT_ROOT, Settings
from src.pipeline import gold_signals, run_all
from src.pipeline.gold_signals import GOLD_TABLE_COLUMNS, GOLD_TABLES

GOLD_VIEWS: tuple[str, ...] = (
    "v_customer_actions",
    "v_order_alerts",
    "v_product_actions",
    "v_seller_actions",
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
        entity_key = GOLD_TABLES[table][0]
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


def test_load_gold_to_postgres_atomic_transaction_and_rollback(
    monkeypatch: pytest.MonkeyPatch,
    make_settings: Callable[..., Settings],
) -> None:
    cfg = make_settings(dataset_version="kaggle_v1")
    events: list[str] = []
    jdbc_calls: list[dict[str, Any]] = []
    executed: list[tuple[str, tuple[object, ...] | None]] = []
    state = {"commits": 0, "connections": 0, "fail_on_insert": 0, "insert_seen": 0, "exited": []}

    row_counts = {
        "customer_signals": 12,
        "order_signals": 25,
        "product_signals": 8,
        "seller_signals": 4,
    }

    class _FakeCursor:
        def __init__(self) -> None:
            self.rowcount = 0

        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def execute(self, query: object, params: tuple[object, ...] | None = None) -> None:
            rendered = _render_sql(query)
            executed.append((rendered, params))
            if rendered.startswith("INSERT INTO gold."):
                state["insert_seen"] += 1
                if state["fail_on_insert"] and state["insert_seen"] == state["fail_on_insert"]:
                    raise RuntimeError("check constraint failed on table #2")
                for tbl, cnt in row_counts.items():
                    if f'gold."{tbl}"' in rendered or f"gold.{tbl}" in rendered:
                        self.rowcount = cnt
                        break
            else:
                self.rowcount = 0

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
            state["exited"].append(exc_type)

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

        def commit(self) -> None:
            state["commits"] += 1

    def _fake_write_pg(
        df: _FakeDataFrame,
        table: str,
        mode: str = "overwrite",
        truncate: bool = True,
        settings: Settings | None = None,
    ) -> None:
        jdbc_calls.append(
            {
                "df": df,
                "table": table,
                "mode": mode,
                "truncate": truncate,
                "settings": settings,
            }
        )

    def _fake_get_connection(_: Settings | None = None) -> _FakeConn:
        state["connections"] += 1
        return _FakeConn()

    monkeypatch.setattr(gold_signals, "write_pg", _fake_write_pg)
    monkeypatch.setattr(gold_signals, "get_connection", _fake_get_connection)

    frames = {table: _FakeDataFrame(table, events) for table in GOLD_TABLE_COLUMNS}

    with pytest.raises(ValueError, match="Missing Gold DataFrame"):
        gold_signals.load_gold_to_postgres(
            {k: v for k, v in frames.items() if k != "seller_signals"},
            "2018-08-31",
            settings=cfg,
        )

    loaded = gold_signals.load_gold_to_postgres(frames, "2018-08-31", settings=cfg)
    assert loaded == row_counts
    assert len(jdbc_calls) == 4
    for call, (table, cols) in zip(jdbc_calls, GOLD_TABLE_COLUMNS.items(), strict=True):
        assert call["table"] == f"staging.{table}"
        assert call["mode"] == "overwrite"
        assert call["truncate"] is False
        assert call["df"].selected_cols == cols

    assert state["connections"] == 1
    assert state["commits"] == 1
    assert state["exited"] == [None]
    assert len(executed) == 12
    for idx, table in enumerate(GOLD_TABLE_COLUMNS):
        del_sql, del_params = executed[idx * 3]
        ins_sql, ins_params = executed[idx * 3 + 1]
        drop_sql, drop_params = executed[idx * 3 + 2]
        assert "DELETE FROM gold." in del_sql and table in del_sql
        assert del_params == (date(2018, 8, 31),)
        assert "INSERT INTO gold." in ins_sql and "staging." in ins_sql and table in ins_sql
        assert ins_params is None
        assert "DROP TABLE IF EXISTS staging." in drop_sql and table in drop_sql
        assert drop_params is None

    # Error on table #2 must abort without committing so PG rolls back all 4 tables.
    jdbc_calls.clear()
    executed.clear()
    state.update(
        {
            "commits": 0,
            "connections": 0,
            "fail_on_insert": 2,
            "insert_seen": 0,
            "exited": [],
        }
    )
    with pytest.raises(RuntimeError, match="table #2"):
        gold_signals.load_gold_to_postgres(frames, "2018-08-31", settings=cfg)
    assert state["connections"] == 1
    assert state["commits"] == 0
    assert state["exited"] == [RuntimeError]


def test_gold_dq_lifecycle_success_and_failure(
    monkeypatch: pytest.MonkeyPatch,
    make_settings: Callable[..., Settings],
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = make_settings(dataset_version="kaggle_v1")
    events: list[str] = []
    starts: list[dict[str, Any]] = []
    completions: list[dict[str, Any]] = []
    pg_loads: list[tuple[str, Settings | None]] = []

    class _FakeReader:
        def parquet(self, uri: str) -> _FakeDataFrame:
            events.append(f"read:{uri}")
            return _FakeDataFrame(uri.rsplit("/", 1)[-1], events)

    class _FakeSpark:
        read = _FakeReader()

    fake_frames: dict[str, _FakeDataFrame] = {}

    def _fake_build(_: object, __: object, ___: str) -> dict[str, _FakeDataFrame]:
        fake_frames.clear()
        for table in GOLD_TABLE_COLUMNS:
            fake_frames[table] = _FakeDataFrame(table, events)
        return dict(fake_frames)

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
    ]

    monkeypatch.setattr(gold_signals, "build_gold_signals", _fake_build)
    monkeypatch.setattr(gold_signals, "evaluate_gold_dq", lambda _s, _t: (good_counts, good_checks))
    monkeypatch.setattr(
        gold_signals,
        "load_gold_to_postgres",
        lambda _t, as_of, settings=None: pg_loads.append((as_of, settings)) or good_counts,
    )
    monkeypatch.setattr(gold_signals, "start_pipeline_run", lambda **kw: starts.append(kw))
    monkeypatch.setattr(
        gold_signals,
        "complete_pipeline_run",
        lambda **kw: completions.append(kw) or len(kw.get("checks", ())),
    )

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
    assert pg_loads[0][0] == "2018-08-31"
    assert len(completions) == 1
    assert completions[0]["status"] == "SUCCESS"
    assert completions[0]["orders_count"] == 20
    assert completions[0]["customers_count"] == 10
    assert completions[0]["checks"] == good_checks
    assert all(df.unpersisted for df in fake_frames.values())
    assert any(
        ev == "parquet:s3a://olist-lake/gold/kaggle_v1/customer_signals/as_of=2018-08-31"
        for ev in events
    )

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
    monkeypatch.setattr(gold_signals, "evaluate_gold_dq", lambda _s, _t: (good_counts, bad_checks))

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
    assert completions[0]["checks"] == bad_checks
    assert all(df.unpersisted for df in fake_frames.values())

    # If recording FAILED in PostgreSQL also crashes, the original ValueError must still propagate.
    def _boom(**_: Any) -> int:
        raise RuntimeError("pg unavailable")

    monkeypatch.setattr(gold_signals, "complete_pipeline_run", _boom)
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

    with pytest.raises(ValueError, match="--skip-pg-load"):
        gold_signals.run_gold_signals(
            object(),  # type: ignore[arg-type]
            dataset_version="eval_injected_v1",
            as_of_date="2018-08-31",
            settings=cfg,
        )
    for argv in (
        ["--stage", "gold", "--dataset-version", "sample_v1"],
        ["--stage", "all", "--sample"],
    ):
        with pytest.raises(ValueError, match="--skip-pg-load"):
            run_all.main(argv)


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

"""Pure-Python unit tests for config, Spark/JDBC helpers, and Bronze contracts."""

from __future__ import annotations

import logging
import time
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import psycopg
import pytest

from src.common.config import (
    DEFAULT_SPARK_PACKAGES,
    _quote_libpq_value,
    get_settings,
    validate_required_columns,
)
from src.common.logging_utils import configure_logging
from src.common.spark_pg import build_spark_configs, jdbc_properties
from src.pipeline.bronze_ingest import (
    EXPECTED_COLUMNS,
    MULTILINE_TABLES,
    RAW_TABLES,
    read_csv_header,
    validate_table_columns,
)
from src.pipeline.run_all import parse_args


def _set_required_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MINIO_ROOT_USER", "test_minio_user")
    monkeypatch.setenv("MINIO_ROOT_PASSWORD", "test_minio_password")
    monkeypatch.setenv("POSTGRES_USER", "test_pg_user")
    monkeypatch.setenv("POSTGRES_PASSWORD", "test_pg_password")


def test_get_settings_preserves_empty_spark_packages(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_required_env(monkeypatch)
    monkeypatch.setenv("SPARK_PACKAGES", "")
    monkeypatch.delenv("SPARK_S3A_MAGIC_COMMITTER", raising=False)

    cfg = get_settings()
    assert cfg.spark_packages == ""
    assert cfg.spark_s3a_magic_committer is False

    monkeypatch.setenv("SPARK_S3A_MAGIC_COMMITTER", "true")
    cfg_forced = get_settings()
    assert cfg_forced.spark_packages == ""
    assert cfg_forced.spark_s3a_magic_committer is True


def test_get_settings_auto_magic_committer_from_packages(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_required_env(monkeypatch)
    monkeypatch.delenv("SPARK_S3A_MAGIC_COMMITTER", raising=False)

    monkeypatch.setenv("SPARK_PACKAGES", DEFAULT_SPARK_PACKAGES)
    assert get_settings().spark_s3a_magic_committer is True

    monkeypatch.setenv("SPARK_PACKAGES", "org.postgresql:postgresql:42.7.4")
    assert get_settings().spark_s3a_magic_committer is False


def test_build_spark_configs_packages_and_committer(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_required_env(monkeypatch)
    base_cfg = get_settings()

    offline_cfg = replace(
        base_cfg,
        minio_endpoint="http://minio:9000",
        spark_packages="",
        spark_s3a_magic_committer=True,
    )
    offline_configs = build_spark_configs(offline_cfg)
    assert "spark.jars.packages" not in offline_configs
    assert offline_configs["spark.hadoop.fs.s3a.committer.name"] == "magic"
    assert offline_configs["spark.hadoop.fs.s3a.committer.magic.enabled"] == "true"
    assert offline_configs["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert offline_configs["spark.hadoop.fs.s3a.fast.upload"] == "true"
    assert offline_configs["spark.hadoop.fs.s3a.connection.maximum"] == "64"
    assert offline_configs["spark.sql.shuffle.partitions"] == "8"

    tls_cfg = replace(
        base_cfg,
        minio_endpoint="https://s3.example.com",
        spark_packages="org.postgresql:postgresql:42.7.4",
        spark_s3a_magic_committer=False,
        spark_shuffle_partitions=32,
    )
    tls_configs = build_spark_configs(tls_cfg)
    assert tls_configs["spark.jars.packages"] == "org.postgresql:postgresql:42.7.4"
    assert "spark.hadoop.fs.s3a.committer.name" not in tls_configs
    assert tls_configs["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "true"
    assert tls_configs["spark.sql.shuffle.partitions"] == "32"


def test_jdbc_properties_tuning(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_required_env(monkeypatch)
    props = jdbc_properties(get_settings())
    assert props["reWriteBatchedInserts"] == "true"
    assert props["fetchsize"] == "10000"
    assert props["batchsize"] == "10000"
    assert props["driver"] == "org.postgresql.Driver"


def test_read_csv_header_strips_utf8_bom(tmp_path: Path) -> None:
    csv_path = tmp_path / "product_category_name_translation.csv"
    csv_path.write_bytes(
        b"\xef\xbb\xbfproduct_category_name,product_category_name_english\ncama,bed\n"
    )
    assert read_csv_header(csv_path) == [
        "product_category_name",
        "product_category_name_english",
    ]


def test_read_csv_header_rejects_empty_file(tmp_path: Path) -> None:
    csv_path = tmp_path / "empty.csv"
    csv_path.write_bytes(b"")
    with pytest.raises(ValueError, match="no header row"):
        read_csv_header(csv_path)


def test_validate_table_columns_accepts_exact_and_superset() -> None:
    exact = list(EXPECTED_COLUMNS["orders"])
    validate_table_columns("orders", exact)
    validate_table_columns("orders", [*exact, "extra_optional_col"])


def test_validate_table_columns_rejects_missing_and_unknown() -> None:
    incomplete = [col for col in EXPECTED_COLUMNS["orders"] if col != "customer_id"]
    with pytest.raises(ValueError, match="customer_id"):
        validate_table_columns("orders", incomplete)

    with pytest.raises(ValueError, match="Unknown table"):
        validate_table_columns("nonexistent_table", ["id"])


def test_bronze_contract_constants() -> None:
    assert MULTILINE_TABLES == frozenset({"order_reviews"})
    assert set(EXPECTED_COLUMNS) == set(RAW_TABLES)


def test_read_csv_header_rejects_duplicate_columns(tmp_path: Path) -> None:
    csv_path = tmp_path / "dup.csv"
    csv_path.write_text("order_id,customer_id,order_id\n1,2,3\n", encoding="utf-8")
    with pytest.raises(ValueError, match="duplicate header column"):
        read_csv_header(csv_path)


def test_validate_table_columns_rejects_duplicates() -> None:
    cols = [*EXPECTED_COLUMNS["sellers"], "seller_id"]
    with pytest.raises(ValueError, match="duplicate column"):
        validate_table_columns("sellers", cols)


def test_parse_args_validates_positive_ints_and_fail_on_corrupt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_required_env(monkeypatch)

    default_args = parse_args([])
    assert default_args.fail_on_corrupt is True

    args = parse_args(["--max-workers", "2", "--max-files-per-trigger", "5", "--fail-on-corrupt"])
    assert args.max_workers == 2
    assert args.max_files_per_trigger == 5
    assert args.fail_on_corrupt is True

    allow_args = parse_args(["--allow-corrupt"])
    assert allow_args.fail_on_corrupt is False

    with pytest.raises(SystemExit):
        parse_args(["--fail-on-corrupt", "--allow-corrupt"])

    for bad_argv in (
        ["--max-workers", "0"],
        ["--max-workers", "-3"],
        ["--max-files-per-trigger", "0"],
        ["--max-files-per-trigger", "-1"],
        ["--reap-stale-minutes", "-1"],
    ):
        with pytest.raises(SystemExit):
            parse_args(bad_argv)


def test_parse_args_sample_version_and_reap_stale_minutes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_required_env(monkeypatch)
    monkeypatch.setenv("DATASET_VERSION", "kaggle_v1")

    default_args = parse_args([])
    assert default_args.dataset_version == "kaggle_v1"
    assert default_args.reap_stale_minutes == 180

    sample_args = parse_args(["--sample"])
    assert sample_args.sample is True
    assert sample_args.dataset_version == "sample_v1"

    custom_sample = parse_args(["--sample", "--dataset-version", "sample_v2"])
    assert custom_sample.dataset_version == "sample_v2"

    with pytest.raises(ValueError, match="--sample cannot be combined"):
        parse_args(["--sample", "--dataset-version", "kaggle_v1"])

    disabled_reap = parse_args(["--reap-stale-minutes", "0"])
    assert disabled_reap.reap_stale_minutes == 0

    custom_reap = parse_args(["--reap-stale-minutes", "45"])
    assert custom_reap.reap_stale_minutes == 45


def test_config_libpq_quoting_connect_kwargs_and_yoyo_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from src.common import db

    _set_required_env(monkeypatch)
    assert _quote_libpq_value("simple_val") == "simple_val"
    assert _quote_libpq_value("") == "''"
    assert _quote_libpq_value("has space") == "'has space'"
    assert _quote_libpq_value("p'ass\\word") == "'p\\'ass\\\\word'"

    monkeypatch.setenv("POSTGRES_HOST", "db.local")
    monkeypatch.setenv("POSTGRES_DB", "olist analytics")
    monkeypatch.setenv("POSTGRES_USER", "u@ser:1")
    monkeypatch.setenv("POSTGRES_PASSWORD", "p@ss/w'o\\rd#1 ?")
    cfg = get_settings()

    assert cfg.psycopg_dsn == (
        "host=db.local port=5432 "
        "dbname='olist analytics' "
        "user=u@ser:1 "
        "password='p@ss/w\\'o\\\\rd#1 ?'"
    )
    assert cfg.psycopg_connect_kwargs() == {
        "host": "db.local",
        "port": 5432,
        "dbname": "olist analytics",
        "user": "u@ser:1",
        "password": "p@ss/w'o\\rd#1 ?",
    }
    assert cfg.psycopg_connect_kwargs(user="agent_reader", password="pw", connect_timeout=7) == {
        "host": "db.local",
        "port": 5432,
        "dbname": "olist analytics",
        "user": "agent_reader",
        "password": "pw",
        "connect_timeout": 7,
    }
    assert db.yoyo_database_url(cfg) == (
        "postgresql+psycopg://u%40ser%3A1:p%40ss%2Fw%27o%5Crd%231%20%3F"
        "@db.local:5432/olist analytics"
    )


def test_settings_layer_root_and_lake_uri_base_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_required_env(monkeypatch)
    monkeypatch.setenv("MINIO_BUCKET", "olist-lake")
    monkeypatch.setenv("DATASET_VERSION", "kaggle_v1")
    cfg = get_settings()

    assert cfg.layer_root("silver") == "s3a://olist-lake/silver/kaggle_v1"
    assert cfg.layer_root("gold", dataset_version="eval_v1") == "s3a://olist-lake/gold/eval_v1"
    assert cfg.layer_root("silver", base_uri="file:///tmp/silver/") == "file:///tmp/silver"
    assert cfg.lake_uri("silver", "orders") == "s3a://olist-lake/silver/kaggle_v1/orders"
    assert (
        cfg.lake_uri("silver", "orders", base_uri="file:///tmp/silver/")
        == "file:///tmp/silver/orders"
    )


def test_validate_required_columns_missing_and_duplicates() -> None:
    validate_required_columns(["a", "b", "c"], "tbl", ("a", "b"), check_duplicates=True)
    validate_required_columns(["a", "a", "b"], "tbl", ("a", "b"), check_duplicates=False)

    with pytest.raises(ValueError, match=r"\[Bronze\] Schema contract violation.*duplicate"):
        validate_required_columns(
            ["a", "b", "a", "b", "a"],
            "orders",
            ("a", "b"),
            check_duplicates=True,
            context="Bronze",
        )

    with pytest.raises(ValueError, match=r"\[Silver\] Schema contract violation.*missing.*'c'"):
        validate_required_columns(["a", "b"], "orders", ("a", "c"), context="Silver")


def test_configure_logging_sets_utc_formatter_on_existing_handlers() -> None:
    root = logging.getLogger()
    prev_level = root.level
    dummy = logging.StreamHandler()
    root.addHandler(dummy)
    try:
        configure_logging("DEBUG")
        assert root.level == logging.DEBUG
        assert dummy.formatter is not None
        assert dummy.formatter.converter is time.gmtime
        assert "%(asctime)s" in (dummy.formatter._fmt or "")
        configure_logging("getLogger")
        assert root.level == logging.INFO
    finally:
        root.removeHandler(dummy)
        root.setLevel(prev_level)


def test_logging_formatters_and_summary_table() -> None:
    import json

    from src.common.logging_utils import (
        JsonLogFormatter,
        PrettyConsoleFormatter,
        format_summary_table,
    )

    record = logging.LogRecord(
        name="src.pipeline.silver.facts",
        level=logging.WARNING,
        pathname="facts.py",
        lineno=1,
        msg="something flagged",
        args=(),
        exc_info=None,
    )
    pretty = PrettyConsoleFormatter(use_color=False).format(record)
    assert "WARNING" in pretty
    assert "[silver.facts]" in pretty

    record_with_stack = logging.LogRecord(
        name="src.pipeline.silver.facts",
        level=logging.ERROR,
        pathname="facts.py",
        lineno=1,
        msg="boom",
        args=(),
        exc_info=None,
        sinfo="Stack (most recent call last):\n  frame",
    )
    colored = PrettyConsoleFormatter(use_color=True).format(record_with_stack)
    assert "Stack (most recent call last):" in colored

    as_json = json.loads(JsonLogFormatter().format(record))
    assert as_json["level"] == "WARNING"
    assert as_json["logger"] == "src.pipeline.silver.facts"
    assert as_json["msg"] == "something flagged"

    table_str = format_summary_table(
        "Test Summary",
        ("Table", "Rows"),
        [["orders", "10"], ["TOTAL", "10"]],
        right_align={1},
    )
    assert "Test Summary" in table_str
    assert "| orders |   10 |" in table_str
    assert "| TOTAL  |   10 |" in table_str


def test_get_settings_spark_shuffle_partitions(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_required_env(monkeypatch)
    monkeypatch.delenv("SPARK_SHUFFLE_PARTITIONS", raising=False)
    assert get_settings().spark_shuffle_partitions == 8

    monkeypatch.setenv("SPARK_SHUFFLE_PARTITIONS", "32")
    assert get_settings().spark_shuffle_partitions == 32

    for bad_value in ("0", "-4", "abc"):
        monkeypatch.setenv("SPARK_SHUFFLE_PARTITIONS", bad_value)
        with pytest.raises(ValueError, match="SPARK_SHUFFLE_PARTITIONS"):
            get_settings()


def test_db_complete_pipeline_run_and_batch_checks_single_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from src.common import db

    _set_required_env(monkeypatch)
    cfg = get_settings()

    events: list[tuple[str, object]] = []
    connections_opened = 0

    class _FakeCursor:
        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def execute(self, sql_text: str, params: tuple[object, ...]) -> None:
            events.append(("execute", (sql_text, params)))

        def executemany(self, sql_text: str, rows: list[tuple[object, ...]]) -> None:
            events.append(("executemany", (sql_text, rows)))

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

        def commit(self) -> None:
            events.append(("commit", None))

    def _fake_get_connection(_: object = None) -> _FakeConn:
        nonlocal connections_opened
        connections_opened += 1
        return _FakeConn()

    monkeypatch.setattr(db, "get_connection", _fake_get_connection)

    sample_checks = [
        db.make_dq_check("bronze_corrupt_records", "silver.orders", "P0", True, 0, "ok"),
        db.make_dq_check("null_primary_key", "silver.orders", "P0", False, 2, "2 null PKs"),
    ]

    written_empty = db.complete_pipeline_run(
        run_id="r1",
        status="FAILED",
        orders_count=10,
        customers_count=9,
        notes="boom",
        settings=cfg,
    )
    assert written_empty == 0
    assert connections_opened == 1
    assert [e[0] for e in events] == ["execute", "commit"]
    fin_sql, fin_params = events[0][1]  # type: ignore[misc]
    assert "UPDATE dq.pipeline_runs" in fin_sql
    assert fin_params[1:] == ("FAILED", 10, 9, "boom", "r1")

    events.clear()
    connections_opened = 0
    written = db.complete_pipeline_run(
        run_id="r2",
        status="SUCCESS",
        checks=sample_checks,
        orders_count=100,
        customers_count=90,
        notes="done",
        settings=cfg,
    )
    assert written == 2
    assert connections_opened == 1
    assert [e[0] for e in events] == ["execute", "executemany", "execute", "commit"]
    del_sql, del_params = events[0][1]  # type: ignore[misc]
    assert "DELETE FROM dq.dq_check_results WHERE run_id = %s" in del_sql
    assert del_params == ("r2",)
    exec_sql, exec_params = events[2][1]  # type: ignore[misc]
    assert "UPDATE dq.pipeline_runs" in exec_sql
    assert exec_params[1:] == ("SUCCESS", 100, 90, "done", "r2")


def test_db_make_finalize_and_record_dq_failure(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from src.common import db

    _set_required_env(monkeypatch)
    cfg = get_settings()

    chk = db.make_dq_check("non_empty", "gold.orders", "P0", False, 3, "failed")
    assert chk == {
        "rule_name": "non_empty",
        "target_table": "gold.orders",
        "severity": "P0",
        "passed": False,
        "failed_row_count": 3,
        "details": "failed",
    }

    calls: list[dict[str, object]] = []

    def _fake_complete(**kw: object) -> int:
        calls.append(kw)
        return len(kw.get("checks", ()))  # type: ignore[arg-type]

    monkeypatch.setattr(db, "complete_pipeline_run", _fake_complete)

    status, written = db.finalize_dq_run(
        stage="Bronze",
        run_id="r_warn",
        checks=[chk],
        elapsed_s=1.25,
        settings=cfg,
        orders_count=10,
        customers_count=8,
        warn_on_p0_fail=True,
    )
    assert (status, written) == ("WARN", 1)
    assert calls[0]["status"] == "WARN"
    assert "1 failed P0 check(s)" in str(calls[0]["notes"])

    status_ok, written_ok = db.finalize_dq_run(
        stage="Gold",
        run_id="r_ok",
        checks=[chk],
        elapsed_s=2.0,
        settings=cfg,
        warn_on_p0_fail=False,
        detail="as_of=2018-08-31, load_pg=True",
    )
    assert (status_ok, written_ok) == ("SUCCESS", 1)
    assert calls[1]["status"] == "SUCCESS"
    assert "as_of=2018-08-31, load_pg=True" in str(calls[1]["notes"])

    db.record_dq_failure(
        stage="Silver",
        run_id="r_fail",
        error=ValueError("z" * 2500),
        elapsed_s=0.5,
        settings=cfg,
        checks=[chk],
        context_detail="1/8 tables completed",
    )
    assert calls[2]["status"] == "FAILED"
    assert len(str(calls[2]["notes"])) == 2000
    assert "1/8 tables completed" in str(calls[2]["notes"])

    def _boom(**_: object) -> int:
        raise RuntimeError("pg offline")

    monkeypatch.setattr(db, "complete_pipeline_run", _boom)
    with caplog.at_level(logging.WARNING):
        db.record_dq_failure(
            stage="Gold",
            run_id="r_fail_2",
            error=ValueError("orig"),
            elapsed_s=0.5,
            settings=cfg,
        )
    assert any("pg offline" in rec.getMessage() for rec in caplog.records)


def test_db_get_connection_passes_connect_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    from src.common import db

    _set_required_env(monkeypatch)
    cfg = get_settings()
    calls: list[dict[str, object]] = []

    def _fake_connect(**kwargs: object) -> object:
        calls.append(kwargs)
        return object()

    monkeypatch.setattr(db.psycopg, "connect", _fake_connect)
    db.get_connection(cfg)
    db.get_connection(cfg, connect_timeout=5, user="agent_reader", password="secret")
    assert calls == [
        cfg.psycopg_connect_kwargs(connect_timeout=10),
        cfg.psycopg_connect_kwargs(user="agent_reader", password="secret", connect_timeout=5),
    ]


def test_db_run_with_pg_retry(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from src.common import db

    sleeps: list[float] = []
    monkeypatch.setattr(db.time, "sleep", sleeps.append)

    attempts = 0

    def _flaky() -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise psycopg.OperationalError(f"transient #{attempts}")
        return "recovered"

    with caplog.at_level(logging.WARNING):
        assert db.run_with_pg_retry(_flaky, max_attempts=3, base_delay_s=0.5) == "recovered"
    assert attempts == 3
    assert sleeps == [0.5, 1.0]
    assert any("retrying" in rec.getMessage() for rec in caplog.records)

    # Non-retryable ValueError must propagate immediately on attempt 1.
    sleeps.clear()
    non_retry_attempts = 0

    def _bad_value() -> None:
        nonlocal non_retry_attempts
        non_retry_attempts += 1
        raise ValueError("programming error")

    with pytest.raises(ValueError, match="programming error"):
        db.run_with_pg_retry(_bad_value, max_attempts=3, base_delay_s=0.5)
    assert non_retry_attempts == 1
    assert sleeps == []

    # Exhausting max_attempts re-raises the retryable PostgreSQL error.
    sleeps.clear()
    exhaust_attempts = 0

    def _always_down() -> None:
        nonlocal exhaust_attempts
        exhaust_attempts += 1
        raise psycopg.InterfaceError("connection closed")

    with pytest.raises(psycopg.InterfaceError, match="connection closed"):
        db.run_with_pg_retry(_always_down, max_attempts=3, base_delay_s=0.5)
    assert exhaust_attempts == 3
    assert sleeps == [0.5, 1.0]

    with pytest.raises(ValueError, match="max_attempts"):
        db.run_with_pg_retry(lambda: None, max_attempts=0)


def test_db_sync_agent_reader_password_warns_when_empty(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from src.common import db

    _set_required_env(monkeypatch)
    monkeypatch.setenv("POSTGRES_AGENT_PASSWORD", "")
    cfg = get_settings()

    def _unexpected_connect(_: object = None) -> object:
        raise AssertionError("get_connection must not be called when agent password is empty")

    monkeypatch.setattr(db, "get_connection", _unexpected_connect)

    with caplog.at_level(logging.WARNING):
        db.sync_agent_reader_password(cfg)
    assert any(
        "POSTGRES_AGENT_PASSWORD is empty" in rec.getMessage()
        and cfg.postgres_agent_user in rec.getMessage()
        for rec in caplog.records
    )


def test_db_start_pipeline_run_uses_on_conflict_do_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from src.common import db

    _set_required_env(monkeypatch)
    cfg = get_settings()
    events: list[tuple[str, object]] = []

    class _FakeCursor:
        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def execute(self, sql_text: str, params: tuple[object, ...]) -> None:
            events.append(("execute", (sql_text, params)))

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

        def commit(self) -> None:
            events.append(("commit", None))

    monkeypatch.setattr(db, "get_connection", lambda _=None: _FakeConn())
    db.start_pipeline_run("r_idem", "kaggle_v1", "gold_batch", "2018-08-31", settings=cfg)
    assert [e[0] for e in events] == ["execute", "commit"]
    ins_sql, ins_params = events[0][1]  # type: ignore[misc]
    assert "INSERT INTO dq.pipeline_runs" in ins_sql
    assert "ON CONFLICT (run_id) DO NOTHING" in ins_sql
    assert ins_params == ("r_idem", "kaggle_v1", "gold_batch", "2018-08-31")


def test_db_apply_migrations_and_sync_password_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from contextlib import nullcontext

    from src.common import db

    _set_required_env(monkeypatch)
    monkeypatch.setenv("POSTGRES_AGENT_PASSWORD", "reader_secret")
    cfg = get_settings()
    sleeps: list[float] = []
    monkeypatch.setattr(db.time, "sleep", sleeps.append)

    pw_attempts = 0
    pw_commits = 0

    class _FakeCursor:
        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def execute(self, _stmt: object) -> None:
            nonlocal pw_attempts
            pw_attempts += 1
            if pw_attempts == 1:
                raise psycopg.OperationalError("transient pw error")

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

        def commit(self) -> None:
            nonlocal pw_commits
            pw_commits += 1

    monkeypatch.setattr(db, "get_connection", lambda _=None: _FakeConn())
    db.sync_agent_reader_password(cfg)
    assert pw_attempts == 2
    assert pw_commits == 1
    assert sleeps == [0.5]

    sleeps.clear()
    mig_attempts = 0
    call_order: list[str] = []
    view_calls: list[tuple[object, object]] = []
    synced: list[object] = []

    class _FakeMigration:
        id = "007_gold_hardening"

    class _FakeBackend:
        def lock(self) -> object:
            return nullcontext()

        def to_apply(self, _migrations: object) -> list[_FakeMigration]:
            return [_FakeMigration()]

        def apply_migrations(self, _to_apply: object) -> None:
            call_order.append("yoyo")

    def _fake_get_backend(_url: str) -> _FakeBackend:
        nonlocal mig_attempts
        mig_attempts += 1
        if mig_attempts == 1:
            raise psycopg.OperationalError("transient migration error")
        return _FakeBackend()

    def _fake_apply_repeatable_views(*, views_dir: object, settings: object) -> list[str]:
        call_order.append("views")
        view_calls.append((views_dir, settings))
        return ["gold_views.sql"]

    def _fake_sync(settings: object) -> None:
        call_order.append("sync")
        synced.append(settings)

    monkeypatch.setattr(db, "read_migrations", lambda _dir: [])
    monkeypatch.setattr(db, "get_backend", _fake_get_backend)
    monkeypatch.setattr(db, "apply_repeatable_views", _fake_apply_repeatable_views)
    monkeypatch.setattr(db, "sync_agent_reader_password", _fake_sync)

    applied = db.apply_migrations(settings=cfg)
    assert applied == ["007_gold_hardening"]
    assert mig_attempts == 2
    assert sleeps == [0.5]
    assert call_order == ["yoyo", "views", "sync"]
    assert view_calls == [(cfg.migrations_dir / "views", cfg)]
    assert synced == [cfg]


def test_db_apply_repeatable_views_executes_sorted_and_retries(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from src.common import db

    _set_required_env(monkeypatch)
    cfg = get_settings()
    sleeps: list[float] = []
    monkeypatch.setattr(db.time, "sleep", sleeps.append)

    def _unexpected_conn(_: object = None) -> object:
        raise AssertionError("get_connection should not be called when no SQL files exist")

    monkeypatch.setattr(db, "get_connection", _unexpected_conn)

    assert db.apply_repeatable_views(views_dir=tmp_path / "missing", settings=cfg) == []

    empty_dir = tmp_path / "empty_views"
    empty_dir.mkdir()
    (empty_dir / "README.md").write_text("# not sql\n", encoding="utf-8")
    (empty_dir / "00_empty.sql").write_text("   \n\t  ", encoding="utf-8")
    assert db.apply_repeatable_views(views_dir=empty_dir, settings=cfg) == []

    views_dir = tmp_path / "views"
    views_dir.mkdir()
    (views_dir / "02_b.sql").write_text("SELECT 2;", encoding="utf-8")
    (views_dir / "01_a.sql").write_text("SELECT 1;", encoding="utf-8")
    (views_dir / "README.md").write_text("# ignored\n", encoding="utf-8")
    (views_dir / "03_empty.sql").write_text("  \n", encoding="utf-8")

    attempts = 0
    executed: list[str] = []
    commits = 0

    class _FakeCursor:
        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def execute(self, sql_text: str) -> None:
            executed.append(sql_text)

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

        def commit(self) -> None:
            nonlocal commits
            commits += 1

    def _flaky_get_connection(_: object = None) -> _FakeConn:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise psycopg.OperationalError("transient view error")
        return _FakeConn()

    monkeypatch.setattr(db, "get_connection", _flaky_get_connection)

    applied = db.apply_repeatable_views(views_dir=views_dir, settings=cfg)
    assert applied == ["01_a.sql", "02_b.sql"]
    assert attempts == 2
    assert sleeps == [0.5]
    assert executed == ["SELECT 1;", "SELECT 2;"]
    assert commits == 1


def test_db_mark_stale_runs_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    from src.common import db

    _set_required_env(monkeypatch)
    cfg = get_settings()

    events: list[tuple[str, object]] = []
    state = {"rowcount": 3, "connections": 0}

    class _FakeCursor:
        def __init__(self) -> None:
            self.rowcount = 0

        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def execute(self, sql_text: str, params: tuple[object, ...]) -> None:
            events.append(("execute", (sql_text, params)))
            self.rowcount = state["rowcount"]

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

        def commit(self) -> None:
            events.append(("commit", None))

    def _fake_get_connection(_: object = None) -> _FakeConn:
        state["connections"] += 1
        return _FakeConn()

    monkeypatch.setattr(db, "get_connection", _fake_get_connection)

    updated = db.mark_stale_runs_failed(stale_minutes=120, settings=cfg)
    assert updated == 3
    assert state["connections"] == 1
    assert [e[0] for e in events] == ["execute", "commit"]
    upd_sql, upd_params = events[0][1]  # type: ignore[misc]
    assert "UPDATE dq.pipeline_runs" in upd_sql
    assert "status = 'FAILED'" in upd_sql
    assert "WHERE status = 'RUNNING'" in upd_sql
    assert "AND started_at < %s" in upd_sql
    finished_at, note, cutoff = upd_params
    assert note == "Marked FAILED by stale-run reaper (running > 120 min)."
    assert finished_at - cutoff == timedelta(minutes=120)

    state["rowcount"] = -1
    assert db.mark_stale_runs_failed(stale_minutes=180, settings=cfg) == 0

    connections_before = state["connections"]
    for bad_minutes in (0, -10):
        with pytest.raises(ValueError, match="stale_minutes"):
            db.mark_stale_runs_failed(stale_minutes=bad_minutes, settings=cfg)
    assert state["connections"] == connections_before


def test_postgres_sslmode_and_yoyo_url_encoding(monkeypatch: pytest.MonkeyPatch) -> None:
    from src.common import db

    _set_required_env(monkeypatch)
    monkeypatch.delenv("POSTGRES_SSLMODE", raising=False)
    local_cfg = get_settings()
    assert local_cfg.postgres_sslmode == ""
    assert "sslmode" not in local_cfg.jdbc_url
    assert "sslmode" not in local_cfg.psycopg_dsn
    assert "sslmode" not in local_cfg.psycopg_connect_kwargs()
    assert "sslmode" not in db.yoyo_database_url(local_cfg)

    monkeypatch.setenv("POSTGRES_SSLMODE", "  REQUIRE ")
    monkeypatch.setenv("POSTGRES_USER", "user@org")
    monkeypatch.setenv("POSTGRES_PASSWORD", "p@ss:w/rd#1%2")
    neon_cfg = get_settings()
    assert neon_cfg.postgres_sslmode == "require"
    assert neon_cfg.jdbc_url.endswith("?sslmode=require")
    assert neon_cfg.psycopg_dsn.endswith(" sslmode=require")
    assert neon_cfg.psycopg_connect_kwargs()["sslmode"] == "require"
    assert db.yoyo_database_url(neon_cfg) == (
        "postgresql+psycopg://user%40org:p%40ss%3Aw%2Frd%231%252"
        f"@{neon_cfg.postgres_host}:{neon_cfg.postgres_port}/{neon_cfg.postgres_db}"
        "?sslmode=require"
    )

    monkeypatch.setenv("POSTGRES_SSLMODE", "invalid-mode")
    with pytest.raises(ValueError, match="POSTGRES_SSLMODE"):
        get_settings()

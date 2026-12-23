"""Pure-Python unit tests for config, Spark/JDBC helpers, and Bronze contracts."""

from __future__ import annotations

import logging
import time
from dataclasses import replace
from pathlib import Path

import pytest

from src.common.config import DEFAULT_SPARK_PACKAGES, get_settings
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
    )
    tls_configs = build_spark_configs(tls_cfg)
    assert tls_configs["spark.jars.packages"] == "org.postgresql:postgresql:42.7.4"
    assert "spark.hadoop.fs.s3a.committer.name" not in tls_configs
    assert tls_configs["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "true"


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
    ):
        with pytest.raises(SystemExit):
            parse_args(bad_argv)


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
    finally:
        root.removeHandler(dummy)
        root.setLevel(prev_level)


def test_configure_logging_invalid_level_falls_back_to_info() -> None:
    root = logging.getLogger()
    prev_level = root.level
    try:
        configure_logging("getLogger")
        assert root.level == logging.INFO
    finally:
        root.setLevel(prev_level)

"""Pure-Python unit tests for core Silver constants, config, context, and report helpers."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from typing import Any

import pytest

from src.common.config import Settings
from src.common.logging_utils import (
    JsonLogFormatter,
    PrettyConsoleFormatter,
    bind_log_context,
    get_log_context,
)
from src.pipeline import run_all, silver_clean
from src.pipeline.silver import (
    BRAZIL_LAT_MAX,
    BRAZIL_LAT_MIN,
    BRAZIL_LNG_MAX,
    BRAZIL_LNG_MIN,
    DIACRITIC_FROM,
    DIACRITIC_TO,
    EXTRA_CATEGORY_TRANSLATIONS,
    SILVER_TABLES,
    TITLE_FORM_LAUNCH_DATE,
    VALID_BRAZIL_STATES,
    SilverConfig,
    SilverRunContext,
    SilverRunReport,
    SilverTableStats,
    build_silver_dq_checks,
    canonicalize_category_en,
    dq_logging,
    fail_silver_dq_run,
    log_silver_dq_to_postgres,
    resolve_layer_uri,
)
from src.pipeline.silver.helpers import log_table_stats, table_status_badge


def test_diacritic_translation_tables_match_including_ordinals() -> None:
    assert len(DIACRITIC_FROM) == len(DIACRITIC_TO)
    mapping = str.maketrans(DIACRITIC_FROM, DIACRITIC_TO)
    assert "áàâãéêíóôõúç".translate(mapping) == "aaaaeeiooouc"
    assert "ÁÀÂÃÉÊÍÓÔÕÚÇ".translate(mapping) == "AAAAEEIOOOUC"
    assert "4º centenário 1ª".translate(mapping) == "4o centenario 1a"


def test_extra_category_translations_are_exact() -> None:
    lookup = dict(EXTRA_CATEGORY_TRANSLATIONS)
    assert lookup == {
        "pc_gamer": "pc_gamer",
        "portateis_cozinha_e_preparadores_de_alimentos": "portable_kitchen_and_food_preparers",
    }


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("home_confort", "home_comfort"),
        ("home_confort_2", "home_comfort_2"),
        ("fashio_female_clothing", "fashion_female_clothing"),
        ("costruction_tools_garden", "construction_tools_garden"),
        ("costruction_tools_tools", "construction_tools_tools"),
        ("arts_and_craftmanship", "arts_and_craftsmanship"),
        ("  HOME_COMFORT_2  ", "home_comfort_2"),
        ("health_beauty", "health_beauty"),
        ("", None),
        ("   ", None),
        (None, None),
    ],
)
def test_canonicalize_category_en(raw: str | None, expected: str | None) -> None:
    assert canonicalize_category_en(raw) == expected


def test_brazil_bbox_includes_fernando_de_noronha_and_excludes_outliers() -> None:
    def _in_bbox(lat: float, lng: float) -> bool:
        return (BRAZIL_LAT_MIN <= lat <= BRAZIL_LAT_MAX) and (
            BRAZIL_LNG_MIN <= lng <= BRAZIL_LNG_MAX
        )

    assert _in_bbox(-3.85, -32.42) is True
    assert _in_bbox(-23.55, -46.63) is True
    assert _in_bbox(45.0, -101.4) is False
    assert _in_bbox(-3.85, -10.0) is False


def test_silver_config_validation() -> None:
    cfg = SilverConfig()
    assert cfg.on_corrupt == "quarantine"
    assert cfg.max_records_per_file == 250_000
    assert cfg.max_zip_coord_spread_km == 50.0
    assert TITLE_FORM_LAUNCH_DATE == "2018-04-26"
    assert len(VALID_BRAZIL_STATES) == 27
    assert "SP" in VALID_BRAZIL_STATES

    with pytest.raises(ValueError, match="Unsupported on_corrupt"):
        SilverConfig(on_corrupt="ignore")

    with pytest.raises(ValueError, match="max_records_per_file"):
        SilverConfig(max_records_per_file=0)

    with pytest.raises(ValueError, match="max_zip_coord_spread_km"):
        SilverConfig(max_zip_coord_spread_km=0)


def test_resolve_layer_uri_and_run_context(make_settings: Callable[..., Settings]) -> None:
    cfg = make_settings(dataset_version="kaggle_v1")
    assert (
        resolve_layer_uri("silver", "orders", "kaggle_v1", cfg)
        == "s3a://olist-lake/silver/kaggle_v1/orders"
    )
    assert (
        resolve_layer_uri(
            "silver",
            "orders",
            "kaggle_v1",
            cfg,
            base_uri="file:///tmp/custom_silver/",
        )
        == "file:///tmp/custom_silver/orders"
    )

    default_ctx = SilverRunContext(
        dataset_version="kaggle_v1",
        run_id="r1",
        processed_at_iso="2026-01-01T00:00:00Z",
        silver_cfg=SilverConfig(),
        settings=cfg,
    )
    assert default_ctx.bronze_uri("geolocation") == "s3a://olist-lake/bronze/kaggle_v1/geolocation"
    assert (
        default_ctx.silver_uri("dim_geolocation")
        == "s3a://olist-lake/silver/kaggle_v1/dim_geolocation"
    )
    assert (
        default_ctx.quarantine_uri("geolocation")
        == "s3a://olist-lake/silver/kaggle_v1/_quarantine/geolocation"
    )
    assert (
        default_ctx.null_pk_quarantine_uri("dim_geolocation")
        == "s3a://olist-lake/silver/kaggle_v1/_quarantine/dim_geolocation_null_pk"
    )

    override_ctx = SilverRunContext(
        dataset_version="kaggle_v1",
        run_id="r1",
        processed_at_iso="2026-01-01T00:00:00Z",
        silver_cfg=SilverConfig(),
        settings=cfg,
        bronze_base_uri="file:///tmp/b/",
        silver_base_uri="file:///tmp/s/",
    )
    assert override_ctx.bronze_uri("orders") == "file:///tmp/b/orders"
    assert override_ctx.quarantine_uri("orders") == "file:///tmp/s/_quarantine/orders"


def test_silver_report_serialization_and_status_escalation(
    caplog: pytest.LogCaptureFixture,
) -> None:
    stats = SilverTableStats(
        table="orders",
        input_rows=10,
        corrupt_rows=1,
        null_pk_quarantined=1,
        duplicate_pk_dropped=1,
        output_rows=7,
        cast_error_rows=0,
        orphan_fk_rows=2,
        flagged_rows=3,
        elapsed_s=1.23456,
    )
    report = SilverRunReport(
        run_id="silver_test_01",
        dataset_version="test_v1",
        bronze_base_uri="file:///tmp/bronze",
        silver_base_uri="file:///tmp/silver",
        tables={"orders": stats},
        total_elapsed_s=2.34567,
    )
    assert report.row_counts == {"orders": 7}
    data: dict[str, Any] = report.to_dict()
    assert data["run_id"] == "silver_test_01"
    assert data["total_elapsed_s"] == 2.346
    assert data["tables"]["orders"]["null_pk_quarantined"] == 1
    assert data["tables"]["orders"]["orphan_fk_rows"] == 2
    assert "dim_geolocation" in SILVER_TABLES
    assert "orders" in SILVER_TABLES

    ok_stats = SilverTableStats("orders", 10, 0, 0, 0, 10, 0, 0, 0, 0.5)
    warn_stats = SilverTableStats("customers", 10, 0, 0, 0, 10, 0, 2, 2, 0.5)
    fail_stats = SilverTableStats("products", 10, 1, 0, 0, 9, 0, 0, 0, 0.5)
    assert table_status_badge(ok_stats) == "OK"
    assert table_status_badge(warn_stats) == "WARN"
    assert table_status_badge(fail_stats) == "FAIL"

    with caplog.at_level(logging.INFO):
        log_table_stats("r1", ok_stats)
        log_table_stats("r1", warn_stats)
        log_table_stats("r1", fail_stats)

    levels = [r.levelname for r in caplog.records[-3:]]
    assert levels == ["INFO", "WARNING", "ERROR"]


def test_silver_dq_checks_and_lifecycle(
    monkeypatch: pytest.MonkeyPatch,
    make_settings: Callable[..., Settings],
) -> None:
    cfg = make_settings(dataset_version="kaggle_v1")
    stats = SilverTableStats("orders", 10, 1, 1, 1, 7, 0, 2, 3, 1.2)
    report = SilverRunReport(
        run_id="silver_test_01",
        dataset_version="test_v1",
        bronze_base_uri="file:///tmp/bronze",
        silver_base_uri="file:///tmp/silver",
        tables={"orders": stats},
        total_elapsed_s=2.3,
    )
    by_rule = {str(c["rule_name"]): c for c in build_silver_dq_checks(stats)}
    assert by_rule["bronze_corrupt_records"]["passed"] is False
    assert by_rule["null_primary_key"]["passed"] is False
    assert by_rule["type_cast_errors"]["passed"] is True
    assert by_rule["orphan_foreign_keys"]["failed_row_count"] == 2

    recorded_starts: list[dict[str, Any]] = []
    recorded_completions: list[dict[str, Any]] = []
    monkeypatch.setattr(dq_logging, "start_pipeline_run", lambda **kw: recorded_starts.append(kw))

    def _fake_complete(**kw: Any) -> int:
        recorded_completions.append(kw)
        return len(kw.get("checks", ()))

    monkeypatch.setattr(dq_logging, "complete_pipeline_run", _fake_complete)

    assert log_silver_dq_to_postgres(report, settings=cfg) == 5
    assert len(recorded_starts) == 1
    assert recorded_starts[0]["as_of_date"] == cfg.as_of_date
    assert recorded_completions[0]["status"] == "WARN"
    assert "2 failed P0 quarantine check(s)" in recorded_completions[0]["notes"]
    assert recorded_completions[0]["orders_count"] == 7
    assert len(recorded_completions[0]["checks"]) == 5

    clean_stats = SilverTableStats("orders", 10, 0, 0, 0, 10, 0, 0, 0, 0.8)
    clean_report = SilverRunReport(
        run_id="silver_test_02",
        dataset_version="test_v1",
        bronze_base_uri="file:///tmp/bronze",
        silver_base_uri="file:///tmp/silver",
        tables={"orders": clean_stats},
        total_elapsed_s=1.1,
    )
    assert log_silver_dq_to_postgres(clean_report, settings=cfg, as_of_date="2018-06-30") == 5
    assert len(recorded_starts) == 2
    assert recorded_starts[1]["as_of_date"] == "2018-06-30"
    assert recorded_completions[1]["status"] == "SUCCESS"
    assert "failed P0" not in recorded_completions[1]["notes"]
    assert recorded_completions[1]["orders_count"] == 10


def test_bind_log_context_and_json_formatter() -> None:
    assert get_log_context() == {}
    json_fmt = JsonLogFormatter()
    pretty_fmt = PrettyConsoleFormatter(use_color=False)

    with bind_log_context(
        run_id="run_outer",
        stage="silver",
        ts="override_ts",
        level="FAKE",
        logger="fake.logger",
        msg="fake_msg",
        exc="fake_exc",
    ):
        assert get_log_context()["run_id"] == "run_outer"

        rec = logging.LogRecord(
            name="src.pipeline.silver.runner",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg="hello %s",
            args=("world",),
            exc_info=None,
        )
        rec.fields = {"table": "orders", "stage": "silver_inner", "msg": "blocked"}

        parsed = json.loads(json_fmt.format(rec))
        assert parsed["level"] == "INFO"
        assert parsed["logger"] == "src.pipeline.silver.runner"
        assert parsed["msg"] == "hello world"
        assert parsed["ts"] != "override_ts"
        assert "exc" not in parsed
        assert parsed["run_id"] == "run_outer"
        assert parsed["stage"] == "silver_inner"
        assert parsed["table"] == "orders"

        pretty_line = pretty_fmt.format(rec)
        assert pretty_line.endswith(" INFO    [silver.runner] hello world")
        assert "run_outer" not in pretty_line

        with bind_log_context(run_id="run_nested", dataset_version="v2"):
            assert get_log_context()["run_id"] == "run_nested"
            assert get_log_context()["dataset_version"] == "v2"

        restored = get_log_context()
        assert restored["run_id"] == "run_outer"
        assert "dataset_version" not in restored

    assert get_log_context() == {}


def test_fail_silver_dq_run_records_partial_checks_and_never_masks_error(
    monkeypatch: pytest.MonkeyPatch,
    make_settings: Callable[..., Settings],
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = make_settings(dataset_version="kaggle_v1")
    partial = {
        "dim_geolocation": SilverTableStats("dim_geolocation", 10, 0, 0, 0, 10, 0, 0, 0, 0.4)
    }
    recorded: list[dict[str, Any]] = []

    def _fake_complete(**kw: Any) -> int:
        recorded.append(kw)
        return len(kw.get("checks", ()))

    monkeypatch.setattr(dq_logging, "complete_pipeline_run", _fake_complete)

    fail_silver_dq_run(
        run_id="silver_fail_01",
        error=ValueError("x" * 2500),
        partial_tables=partial,
        elapsed_s=1.5,
        settings=cfg,
    )
    assert recorded[0]["status"] == "FAILED"
    assert len(recorded[0]["checks"]) == 5
    assert len(recorded[0]["notes"]) == 2000
    assert "ValueError" in recorded[0]["notes"]

    def _boom(**_: Any) -> int:
        raise RuntimeError("pg down")

    monkeypatch.setattr(dq_logging, "complete_pipeline_run", _boom)
    with caplog.at_level(logging.WARNING):
        fail_silver_dq_run(
            run_id="silver_fail_02",
            error=ValueError("original"),
            partial_tables=partial,
            elapsed_s=2.0,
            settings=cfg,
        )
    assert any("pg down" in rec.getMessage() for rec in caplog.records)


def test_run_all_and_silver_cli_parse_args(
    monkeypatch: pytest.MonkeyPatch,
    make_settings: Callable[..., Settings],
) -> None:
    cfg = make_settings(dataset_version="kaggle_v1")
    monkeypatch.setattr(run_all, "get_settings", lambda: cfg)
    monkeypatch.setattr(silver_clean, "get_settings", lambda: cfg)

    default_args = run_all.parse_args([])
    assert default_args.stage == "bronze"
    assert default_args.on_corrupt == "quarantine"
    assert default_args.fail_on_corrupt is True
    assert default_args.skip_dq_log is False
    assert default_args.skip_location_ref is False

    gold_args = run_all.parse_args(["--stage", "gold", "--skip-location-ref"])
    assert gold_args.stage == "gold"
    assert gold_args.skip_location_ref is True

    allow_args = run_all.parse_args(["--stage", "bronze-silver", "--allow-corrupt"])
    assert allow_args.stage == "bronze-silver"
    assert allow_args.fail_on_corrupt is False

    silver_args = run_all.parse_args(
        [
            "--stage",
            "silver",
            "--on-corrupt",
            "fail",
            "--skip-dq-log",
            "--max-records-per-file",
            "50000",
        ]
    )
    assert silver_args.stage == "silver"
    assert silver_args.on_corrupt == "fail"
    assert silver_args.skip_dq_log is True
    assert silver_args.max_records_per_file == 50000

    both_args = run_all.parse_args(["--stage", "bronze-silver", "--fail-on-corrupt"])
    assert both_args.stage == "bronze-silver"
    assert both_args.fail_on_corrupt is True

    cli_args = silver_clean.parse_args(["--skip-dq-log", "--max-records-per-file", "100000"])
    assert cli_args.skip_dq_log is True
    assert cli_args.max_records_per_file == 100000

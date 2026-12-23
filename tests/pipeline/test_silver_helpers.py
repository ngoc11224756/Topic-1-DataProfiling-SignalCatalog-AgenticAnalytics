"""Pure-Python unit tests for core Silver constants, config, context, and report helpers."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

import pytest

from src.common.config import Settings
from src.pipeline.silver import (
    BRAZIL_LAT_MAX,
    BRAZIL_LAT_MIN,
    BRAZIL_LNG_MAX,
    BRAZIL_LNG_MIN,
    DIACRITIC_FROM,
    DIACRITIC_TO,
    EXTRA_CATEGORY_TRANSLATIONS,
    SILVER_TABLES,
    SilverConfig,
    SilverRunContext,
    SilverRunReport,
    SilverTableStats,
    canonicalize_category_en,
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

    with pytest.raises(ValueError, match="Unsupported on_corrupt"):
        SilverConfig(on_corrupt="ignore")

    with pytest.raises(ValueError, match="max_records_per_file"):
        SilverConfig(max_records_per_file=0)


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

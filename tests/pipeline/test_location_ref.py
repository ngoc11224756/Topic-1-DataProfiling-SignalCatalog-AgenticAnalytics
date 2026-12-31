"""Unit and PySpark parity tests for `src.pipeline.location_ref`."""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
import psycopg
import pytest

from src.common import db
from src.common.config import Settings
from src.common.location import CityRef, normalize_city_py
from src.pipeline import location_ref
from src.pipeline.location_ref import (
    build_city_ref_from_dataframes,
    build_city_ref_from_local_parquet,
    build_city_ref_from_spark,
    parse_args,
    sync_location_ref_to_postgres,
)
from src.pipeline.silver.helpers import normalize_city


def _make_fake_pg(
    *,
    fail_on_sql_substring: str | None = None,
) -> tuple[Callable[..., Any], dict[str, Any]]:
    state: dict[str, Any] = {
        "connections_opened": 0,
        "received_settings": [],
        "events": [],
        "commit_count": 0,
        "exit_exc_types": [],
    }

    class _FakeCursor:
        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def execute(self, sql_text: str, params: Any = None) -> None:
            state["events"].append(("execute", (sql_text, params)))
            if fail_on_sql_substring and fail_on_sql_substring in sql_text:
                raise RuntimeError("simulated city insert failure")

        def executemany(self, sql_text: str, rows: list[tuple[Any, ...]]) -> None:
            state["events"].append(("executemany", (sql_text, rows)))
            if fail_on_sql_substring and fail_on_sql_substring in sql_text:
                raise RuntimeError("simulated city insert failure")

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(
            self,
            exc_type: type[BaseException] | None,
            exc: BaseException | None,
            tb: Any,
        ) -> None:
            state["exit_exc_types"].append(exc_type)
            return None

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

        def commit(self) -> None:
            state["commit_count"] += 1
            state["events"].append(("commit", None))

    def _fake_get_connection(cfg: Any = None) -> _FakeConn:
        state["connections_opened"] += 1
        state["received_settings"].append(cfg)
        return _FakeConn()

    return _fake_get_connection, state


def test_build_city_ref_deduplicates_entities_and_sorts_deterministically() -> None:
    customers_df = pd.DataFrame(
        [
            ("c1", "u1", "sao paulo", "saopaulo", "SP"),
            ("c2", "u1", "sao paulo", "saopaulo", "SP"),
            ("c3", "u1", "sao paulo", "saopaulo", "SP"),
            ("c4", "u2", "sao paulo", "saopaulo", "SP"),
            ("c5", "u3", "curitiba", "curitiba", "PR"),
            ("c6", "u3", "curitiba", "curitiba", "PR"),
            ("c7", "u3", "curitiba", "curitiba", "PR"),
            ("c8", "u4", "campinas", "campinas", "SP"),
        ],
        columns=[
            "customer_id",
            "customer_unique_id",
            "customer_city",
            "customer_city_norm",
            "customer_state",
        ],
    )
    sellers_df = pd.DataFrame(
        [
            ("s1", "sao paulo", "saopaulo", "SP"),
            ("s1", "sao paulo", "saopaulo", "SP"),
            ("s2", "curitiba", "curitiba", "PR"),
            ("s3", "curitiba", "curitiba", "PR"),
            ("s4", "uberlandia", "uberlandia", "MG"),
            ("s5", "santos", "santos", "SP"),
            ("s6", "bauru", "bauru", "SP"),
        ],
        columns=[
            "seller_id",
            "seller_city",
            "seller_city_norm",
            "seller_state",
        ],
    )

    result = build_city_ref_from_dataframes(customers_df, sellers_df)
    assert result == [
        CityRef("saopaulo", "SP", "São Paulo", 2, 1, True),
        CityRef("curitiba", "PR", "Curitiba", 1, 2, True),
        CityRef("campinas", "SP", "Campinas", 1, 0, False),
        CityRef("uberlandia", "MG", "Uberlandia", 0, 1, False),
        CityRef("bauru", "SP", "Bauru", 0, 1, False),
        CityRef("santos", "SP", "Santos", 0, 1, False),
    ]


def test_build_city_ref_capital_flag_checks_city_and_state_pair() -> None:
    customers_df = pd.DataFrame(
        [
            ("u1", "palmas", "palmas", "TO"),
            ("u2", "palmas", "palmas", "PR"),
            ("u3", "sao paulo", "saopaulo", "SP"),
        ],
        columns=[
            "customer_unique_id",
            "customer_city",
            "customer_city_norm",
            "customer_state",
        ],
    )
    sellers_df = pd.DataFrame(
        columns=["seller_id", "seller_city", "seller_city_norm", "seller_state"]
    )

    by_key = {
        (city.city_norm, city.state_code): city
        for city in build_city_ref_from_dataframes(customers_df, sellers_df)
    }
    assert by_key[("palmas", "TO")].is_capital is True
    assert by_key[("palmas", "TO")].display_city == "Palmas"
    assert by_key[("palmas", "PR")].is_capital is False
    assert by_key[("palmas", "PR")].display_city == "Palmas"
    assert by_key[("saopaulo", "SP")].is_capital is True
    assert by_key[("saopaulo", "SP")].display_city == "São Paulo"


def test_build_city_ref_mode_voting_dedups_per_entity_and_breaks_ties_alphabetically() -> None:
    customers_df = pd.DataFrame(
        [
            ("u_repeat", "ribeirao preto", "ribeiraopreto", "SP"),
            ("u_repeat", "ribeirao preto", "ribeiraopreto", "SP"),
            ("u_repeat", "ribeirao preto", "ribeiraopreto", "SP"),
            ("u_repeat", "ribeirao preto", "ribeiraopreto", "SP"),
            ("u_repeat", "ribeirao preto", "ribeiraopreto", "SP"),
            ("u_clean_1", "ribeirão preto", "ribeiraopreto", "SP"),
            ("u_clean_2", "ribeirão preto", "ribeiraopreto", "SP"),
            ("u_tie_1", "mogi-mirim", "mogimirim", "SP"),
            ("u_tie_2", "mogi mirim", "mogimirim", "SP"),
            ("u_cross", "santo andré", "santoandre", "SP"),
        ],
        columns=[
            "customer_unique_id",
            "customer_city",
            "customer_city_norm",
            "customer_state",
        ],
    )
    sellers_df = pd.DataFrame(
        [
            ("s_cross", "santo andre", "santoandre", "SP"),
        ],
        columns=["seller_id", "seller_city", "seller_city_norm", "seller_state"],
    )

    by_key = {
        (city.city_norm, city.state_code): city
        for city in build_city_ref_from_dataframes(customers_df, sellers_df)
    }
    assert by_key[("ribeiraopreto", "SP")].customer_count == 3
    assert by_key[("ribeiraopreto", "SP")].display_city == "Ribeirão Preto"
    assert by_key[("mogimirim", "SP")].customer_count == 2
    assert by_key[("mogimirim", "SP")].display_city == "Mogi Mirim"
    assert by_key[("santoandre", "SP")].customer_count == 1
    assert by_key[("santoandre", "SP")].seller_count == 1
    assert by_key[("santoandre", "SP")].display_city == "Santo Andre"


def test_build_city_ref_skips_invalid_rows_and_logs_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    customers_df = pd.DataFrame(
        [
            ("u_ok", "campinas", "campinas", "SP", False),
            ("u_inv", "sao paulo", "saopaulo", "SP", True),
            ("u_null", "bad", None, "SP", False),
            ("u_blank", "bad", "   ", "SP", False),
            ("u_xx", "campinas", "campinas", "XX", False),
        ],
        columns=[
            "customer_unique_id",
            "customer_city",
            "customer_city_norm",
            "customer_state",
            "has_invalid_city",
        ],
    )
    sellers_df = pd.DataFrame(
        [
            ("s_ok", "curitiba", "curitiba", "PR", False),
            ("s_inv", "04482255", "saopaulo", "SP", True),
            ("s_xx", "curitiba", "curitiba", "XX", False),
            ("s_none", "curitiba", "curitiba", None, False),
        ],
        columns=[
            "seller_id",
            "seller_city",
            "seller_city_norm",
            "seller_state",
            "has_invalid_city",
        ],
    )

    with caplog.at_level(logging.WARNING, logger="src.pipeline.location_ref"):
        result = build_city_ref_from_dataframes(customers_df, sellers_df)

    assert result == [
        CityRef("campinas", "SP", "Campinas", 1, 0, False),
        CityRef("curitiba", "PR", "Curitiba", 0, 1, True),
    ]
    warnings = [rec.getMessage() for rec in caplog.records if rec.levelno == logging.WARNING]
    assert any("table=customers skipped 1 row(s)" in msg for msg in warnings)
    assert any("table=sellers skipped 2 row(s)" in msg for msg in warnings)


def test_build_city_ref_validates_columns_and_handles_empty_frames() -> None:
    empty_customers = pd.DataFrame(
        columns=[
            "customer_unique_id",
            "customer_city",
            "customer_city_norm",
            "customer_state",
        ]
    )
    empty_sellers = pd.DataFrame(
        columns=["seller_id", "seller_city", "seller_city_norm", "seller_state"]
    )
    assert build_city_ref_from_dataframes(empty_customers, empty_sellers) == []

    all_invalid_customers = pd.DataFrame(
        [
            ("u1", "bad", "bad", "SP", True),
            ("u2", "bad", None, "SP", False),
        ],
        columns=[
            "customer_unique_id",
            "customer_city",
            "customer_city_norm",
            "customer_state",
            "has_invalid_city",
        ],
    )
    assert build_city_ref_from_dataframes(all_invalid_customers, empty_sellers) == []

    missing_cust_col = pd.DataFrame(
        columns=["customer_city", "customer_city_norm", "customer_state"]
    )
    with pytest.raises(ValueError, match="customer_unique_id"):
        build_city_ref_from_dataframes(missing_cust_col, empty_sellers)

    missing_seller_col = pd.DataFrame(columns=["seller_id", "seller_city", "seller_state"])
    with pytest.raises(ValueError, match="seller_city_norm"):
        build_city_ref_from_dataframes(empty_customers, missing_seller_col)


def test_build_city_ref_from_local_parquet(tmp_path: Path) -> None:
    silver_dir = tmp_path / "silver"
    customers_dir = silver_dir / "customers"
    sellers_dir = silver_dir / "sellers"
    customers_dir.mkdir(parents=True)
    sellers_dir.mkdir(parents=True)

    customers_df = pd.DataFrame(
        [
            ("u1", "sao paulo", "saopaulo", "SP", False),
            ("u1", "sao paulo", "saopaulo", "SP", False),
            ("u2", "palmas", "palmas", "PR", False),
            ("u3", "04482255", "saopaulo", "SP", True),
        ],
        columns=[
            "customer_unique_id",
            "customer_city",
            "customer_city_norm",
            "customer_state",
            "has_invalid_city",
        ],
    )
    sellers_df = pd.DataFrame(
        [
            ("s1", "sao paulo", "saopaulo", "SP", False),
            ("s2", "bauru", "bauru", "SP", False),
        ],
        columns=[
            "seller_id",
            "seller_city",
            "seller_city_norm",
            "seller_state",
            "has_invalid_city",
        ],
    )
    customers_df.to_parquet(customers_dir / "part-00000.parquet", index=False)
    sellers_df.to_parquet(sellers_dir / "part-00000.parquet", index=False)

    result = build_city_ref_from_local_parquet(silver_dir)
    assert result == build_city_ref_from_dataframes(customers_df, sellers_df)
    assert result == [
        CityRef("saopaulo", "SP", "São Paulo", 1, 1, True),
        CityRef("palmas", "PR", "Palmas", 1, 0, False),
        CityRef("bauru", "SP", "Bauru", 0, 1, False),
    ]


def test_sync_location_ref_to_postgres_happy_path_and_empty_cities(
    monkeypatch: pytest.MonkeyPatch,
    make_settings: Callable[..., Settings],
) -> None:
    cfg = make_settings(dataset_version="kaggle_v1")
    fake_get_conn, state = _make_fake_pg()
    monkeypatch.setattr(location_ref, "get_connection", fake_get_conn)

    sample_cities = [
        CityRef("saopaulo", "SP", "São Paulo", 10, 5, True),
        CityRef("campinas", "SP", "Campinas", 4, 1, False),
    ]
    counts = sync_location_ref_to_postgres(sample_cities, dataset_version="kaggle_v1", settings=cfg)

    assert counts == {"cities_loaded": 2}
    assert state["connections_opened"] == 1
    assert state["received_settings"] == [cfg]
    assert state["commit_count"] == 1
    assert [ev[0] for ev in state["events"]] == ["execute", "executemany", "commit"]

    delete_sql, _ = state["events"][0][1]
    assert delete_sql == "DELETE FROM gold.city_ref;"

    city_sql, city_rows = state["events"][1][1]
    assert "INSERT INTO gold.city_ref" in city_sql
    assert len(city_rows) == 2
    assert city_rows[0][:7] == ("saopaulo", "SP", "São Paulo", 10, 5, True, "kaggle_v1")
    assert city_rows[1][:7] == ("campinas", "SP", "Campinas", 4, 1, False, "kaggle_v1")
    for row in city_rows:
        assert isinstance(row[7], datetime)
        assert row[7].tzinfo is None

    empty_get_conn, empty_state = _make_fake_pg()
    monkeypatch.setattr(location_ref, "get_connection", empty_get_conn)
    empty_counts = sync_location_ref_to_postgres([], dataset_version="kaggle_v1", settings=cfg)
    assert empty_counts == {"cities_loaded": 0}
    assert empty_state["commit_count"] == 1
    assert [ev[0] for ev in empty_state["events"]] == ["execute", "commit"]


def test_sync_location_ref_to_postgres_does_not_commit_on_error(
    monkeypatch: pytest.MonkeyPatch,
    make_settings: Callable[..., Settings],
) -> None:
    cfg = make_settings(dataset_version="kaggle_v1")
    fake_get_conn, state = _make_fake_pg(fail_on_sql_substring="INSERT INTO gold.city_ref")
    monkeypatch.setattr(location_ref, "get_connection", fake_get_conn)

    sample_cities = [CityRef("saopaulo", "SP", "São Paulo", 10, 5, True)]
    with pytest.raises(RuntimeError, match="simulated city insert failure"):
        sync_location_ref_to_postgres(sample_cities, dataset_version="kaggle_v1", settings=cfg)

    assert state["commit_count"] == 0
    assert state["exit_exc_types"] == [RuntimeError]


def test_sync_location_ref_rejects_non_serving_version_and_retries_transient_error(
    monkeypatch: pytest.MonkeyPatch,
    make_settings: Callable[..., Settings],
) -> None:
    cfg = make_settings(dataset_version="kaggle_v1")
    sample_cities = [CityRef("saopaulo", "SP", "São Paulo", 10, 5, True)]

    def _unexpected_conn(_: Any = None) -> Any:
        raise AssertionError("get_connection must not be called for non-serving version")

    monkeypatch.setattr(location_ref, "get_connection", _unexpected_conn)
    with pytest.raises(ValueError, match="--skip-pg-load"):
        sync_location_ref_to_postgres(sample_cities, dataset_version="sample_v1", settings=cfg)

    called: list[str] = []
    monkeypatch.setattr(location_ref, "get_settings", lambda: cfg)
    monkeypatch.setattr(location_ref, "apply_migrations", lambda **_: called.append("migrate"))
    with pytest.raises(ValueError, match="--skip-pg-load"):
        location_ref.main(["--dataset-version", "eval_injected_v1"])
    assert called == []

    sleeps: list[float] = []
    monkeypatch.setattr(db.time, "sleep", sleeps.append)
    fake_get_conn, state = _make_fake_pg()
    attempts = 0

    def _flaky_get_connection(settings: Any = None) -> Any:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise psycopg.OperationalError("transient disconnect")
        return fake_get_conn(settings)

    monkeypatch.setattr(location_ref, "get_connection", _flaky_get_connection)
    counts = sync_location_ref_to_postgres(sample_cities, dataset_version="kaggle_v1", settings=cfg)
    assert counts == {"cities_loaded": 1}
    assert attempts == 2
    assert sleeps == [0.5]
    assert state["commit_count"] == 1


def test_parse_args_defaults_and_overrides(
    monkeypatch: pytest.MonkeyPatch,
    make_settings: Callable[..., Settings],
) -> None:
    cfg = make_settings(dataset_version="kaggle_v1")
    monkeypatch.setattr(location_ref, "get_settings", lambda: cfg)

    defaults = parse_args([])
    assert defaults.dataset_version == "kaggle_v1"
    assert defaults.silver_dir is None
    assert defaults.silver_base_uri is None
    assert defaults.skip_migrate is False
    assert defaults.dry_run is False

    parsed = parse_args(
        [
            "--dataset-version",
            "custom_v2",
            "--silver-dir",
            "data/lake/silver/custom_v2",
            "--silver-base-uri",
            "file:///tmp/silver",
            "--skip-migrate",
            "--dry-run",
        ]
    )
    assert parsed.dataset_version == "custom_v2"
    assert parsed.silver_dir == Path("data/lake/silver/custom_v2")
    assert parsed.silver_base_uri == "file:///tmp/silver"
    assert parsed.skip_migrate is True
    assert parsed.dry_run is True


def test_normalize_city_py_matches_pyspark_normalize_city(spark: Any) -> None:
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType

    cases: list[tuple[str | None, str | None]] = [
        ("São Paulo", "saopaulo"),
        ("4º centenário", "4ocentenario"),
        ("4o. centenario / PR", "4ocentenario"),
        ("florian&oacute;polis", "florianopolis"),
        ("santa barbara d%26apos%3boeste", "santabarbaradoeste"),
        ("olho d&apos;agua", "olhodagua"),
        ("vendas@creditparts.com.br", None),
        ("https://loja.olist.com", None),
        ("www.example.com", None),
        ("04482255", None),
        ("sao paulo - sp", "saopaulo"),
        ("curitiba / PR", "curitiba"),
        ("rio de janeiro, RJ", "riodejaneiro"),
        ("mogi-guaçu", "mogiguacu"),
        ("sp / sp", None),
        ("cidade", None),
        ("* cidade", None),
        ("null", None),
        ("na", None),
        ("...", None),
        ("\t belo\nhorizonte \r", "belohorizonte"),
        ("", None),
        ("   ", None),
        (None, None),
    ]
    schema = StructType(
        [
            StructField("idx", IntegerType(), False),
            StructField("raw", StringType(), True),
        ]
    )
    city_norm_col, invalid_col = normalize_city("raw")
    spark_rows = (
        spark.createDataFrame([(idx, raw) for idx, (raw, _) in enumerate(cases)], schema=schema)
        .select("idx", "raw", city_norm_col.alias("city_norm"), invalid_col.alias("is_invalid"))
        .orderBy("idx")
        .collect()
    )

    for (raw, expected), row in zip(cases, spark_rows, strict=True):
        py_val = normalize_city_py(raw)
        assert py_val == expected, f"raw={raw!r}: py={py_val!r} != expected={expected!r}"
        assert row["city_norm"] == py_val, f"raw={raw!r}: spark={row['city_norm']!r} != {py_val!r}"
        expected_invalid = raw is not None and raw.strip() != "" and expected is None
        assert row["is_invalid"] is expected_invalid, f"raw={raw!r}: invalid mismatch"

    keep_suffix_cases: list[tuple[str | None, str | None]] = [
        ("sao paulo - sp", "saopaulosp"),
        ("rio de janeiro / rj", "riodejaneirorj"),
        ("n/a", None),
    ]
    keep_norm_col, _ = normalize_city("raw", strip_state_suffix=False)
    keep_rows = (
        spark.createDataFrame(
            [(idx, raw) for idx, (raw, _) in enumerate(keep_suffix_cases)],
            schema=schema,
        )
        .select("idx", keep_norm_col.alias("city_norm"))
        .orderBy("idx")
        .collect()
    )
    for (raw, expected), row in zip(keep_suffix_cases, keep_rows, strict=True):
        py_val = normalize_city_py(raw, strip_state_suffix=False)
        assert py_val == expected == row["city_norm"]


def test_build_city_ref_from_spark_matches_dataframes(
    spark: Any,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from pyspark.sql.types import BooleanType, StringType, StructField, StructType

    silver_dir = tmp_path / "silver"
    customers_dir = silver_dir / "customers"
    sellers_dir = silver_dir / "sellers"

    customer_cols = [
        "customer_id",
        "customer_unique_id",
        "customer_city",
        "customer_city_norm",
        "customer_state",
        "has_invalid_city",
    ]
    customer_rows: list[tuple[Any, ...]] = [
        ("c1", "u1", "sao paulo", "saopaulo", "SP", False),
        ("c2", "u1", "sao paulo", "saopaulo", "SP", False),
        ("c3", "u1", "sao paulo", "saopaulo", "SP", False),
        ("c4", "u2", "palmas", "palmas", "TO", False),
        ("c5", "u3", "palmas", "palmas", "PR", False),
        ("c6", "u4", "ribeirao preto", "ribeiraopreto", "SP", False),
        ("c7", "u4", "ribeirao preto", "ribeiraopreto", "SP", False),
        ("c8", "u4", "ribeirao preto", "ribeiraopreto", "SP", False),
        ("c9", "u4", "ribeirao preto", "ribeiraopreto", "SP", False),
        ("c10", "u5", "ribeirão preto", "ribeiraopreto", "SP", False),
        ("c11", "u6", "ribeirão preto", "ribeiraopreto", "SP", False),
        ("c12", "u7", "  campinas\t", " CAMPINAS ", "sp", False),
        ("c13", "u8", "sao paulo", "saopaulo", "SP", True),
        ("c14", "u9", "bad", None, "SP", False),
        ("c15", "u10", "bad", "   ", "SP", False),
        ("c16", "u11", "campinas", "campinas", "XX", False),
        ("c17", "u12", "campinas", "campinas", None, False),
        ("c18", "   ", "campinas", "campinas", "SP", False),
        ("c19", None, "campinas", "campinas", "SP", False),
    ]
    seller_cols = [
        "seller_id",
        "seller_city",
        "seller_city_norm",
        "seller_state",
        "has_invalid_city",
    ]
    seller_rows: list[tuple[str | None, str | None, str | None, str | None, bool | None]] = [
        ("s1", "sao paulo", "saopaulo", "SP", False),
        ("s2", "mogi-mirim", "mogimirim", "SP", False),
        ("s2", "mogi-mirim", "mogimirim", "SP", False),
        ("s3", "mogi mirim", "mogimirim", "SP", False),
        ("s4", None, "bauru", "SP", None),
        ("s5", "04482255", "saopaulo", "SP", True),
        ("s6", "bauru", "bauru", "XX", False),
        ("   ", "bauru", "bauru", "SP", False),
    ]

    customer_schema = StructType(
        [
            StructField("customer_id", StringType(), True),
            StructField("customer_unique_id", StringType(), True),
            StructField("customer_city", StringType(), True),
            StructField("customer_city_norm", StringType(), True),
            StructField("customer_state", StringType(), True),
            StructField("has_invalid_city", BooleanType(), True),
        ]
    )
    seller_schema = StructType(
        [
            StructField("seller_id", StringType(), True),
            StructField("seller_city", StringType(), True),
            StructField("seller_city_norm", StringType(), True),
            StructField("seller_state", StringType(), True),
            StructField("has_invalid_city", BooleanType(), True),
        ]
    )
    spark.createDataFrame(customer_rows, schema=customer_schema).write.mode("overwrite").parquet(
        str(customers_dir)
    )
    spark.createDataFrame(seller_rows, schema=seller_schema).write.mode("overwrite").parquet(
        str(sellers_dir)
    )

    customers_df = pd.DataFrame(customer_rows, columns=customer_cols)
    sellers_df = pd.DataFrame(seller_rows, columns=seller_cols)

    with caplog.at_level(logging.WARNING, logger="src.pipeline.location_ref"):
        spark_cities = build_city_ref_from_spark(
            spark,
            str(customers_dir),
            str(sellers_dir),
            run_id="loc_run_01",
        )
    df_cities = build_city_ref_from_dataframes(customers_df, sellers_df)
    local_cities = build_city_ref_from_local_parquet(silver_dir)

    expected = [
        CityRef("ribeiraopreto", "SP", "Ribeirão Preto", 3, 0, False),
        CityRef("saopaulo", "SP", "São Paulo", 1, 1, True),
        CityRef("palmas", "PR", "Palmas", 1, 0, False),
        CityRef("campinas", "SP", "Campinas", 1, 0, False),
        CityRef("palmas", "TO", "Palmas", 1, 0, True),
        CityRef("mogimirim", "SP", "Mogi Mirim", 0, 2, False),
        CityRef("bauru", "SP", "Bauru", 0, 1, False),
    ]
    assert spark_cities == expected
    assert df_cities == expected
    assert local_cities == expected

    warnings = [rec.getMessage() for rec in caplog.records if rec.levelno == logging.WARNING]
    assert any("run_id=loc_run_01 table=customers skipped 2 row(s)" in msg for msg in warnings)
    assert any("run_id=loc_run_01 table=sellers skipped 1 row(s)" in msg for msg in warnings)

    empty_cust_dir = tmp_path / "empty_silver" / "customers"
    empty_sell_dir = tmp_path / "empty_silver" / "sellers"
    spark.createDataFrame([], schema=customer_schema).write.mode("overwrite").parquet(
        str(empty_cust_dir)
    )
    spark.createDataFrame([], schema=seller_schema).write.mode("overwrite").parquet(
        str(empty_sell_dir)
    )
    assert build_city_ref_from_spark(spark, str(empty_cust_dir), str(empty_sell_dir)) == []

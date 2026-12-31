"""Test bộ kiểm tra chất lượng M3 trên dữ liệu giả lập nhỏ."""

from __future__ import annotations

import re
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from src.dq import suite
from src.dq.rules import SIGNAL_RULES, SILVER_KEYS
from src.pipeline.gold_signals import GOLD_TABLE_COLUMNS

DAY = date(2018, 8, 31)
TS = "timestamp"
GOLD_SCHEMAS = {
    "customer_signals": "as_of_date date, customer_unique_id string, monetary_total double, "
    "customer_sector string, installment_preference string, customer_status string, "
    "days_since_delivery int, last_monthly_payment double, last_installments int",
    "order_signals": "as_of_date date, order_id string, basket_type string, "
    "region_late_risk string, region_late_rate_prior double, days_to_promise_at_handover int",
    "product_signals": "as_of_date date, product_id string, category string, "
    "product_recent_orders int, product_growth string, category_growth string, "
    "category_season string, product_early_bad_reviews int",
    "seller_signals": "as_of_date date, seller_id string, seller_order_drop double, "
    "seller_first_30d_orders int, seller_prior_bad_rate double, orders_30d int",
}
GOLD_ROWS = {
    "customer_signals": [
        (DAY, f"c{i}", 100.0, "pet_shop", "cc_1x", "ready_to_reoffer", 20, 10.0, 1)
        for i in range(20)
    ],
    "order_signals": [(DAY, f"o{i}", "1_item", "low_risk", 0.05, 6) for i in range(20)],
    "product_signals": [
        (DAY, f"p{i}", "toys", 1, "steady", "stable", "christmas", 1) for i in range(20)
    ],
    "seller_signals": [(DAY, f"s{i}", 0.2, 1, 0.1, 4) for i in range(20)],
}
SILVER_SCHEMAS = {
    "customers": "customer_id string, customer_city_norm string",
    "sellers": "seller_id string, seller_city_norm string",
    "products": "product_id string, product_category_name_pt string, "
    "product_category_name_en string, has_untranslated_category boolean, "
    "product_weight_g int, has_invalid_weight boolean, has_cast_error boolean",
    "dim_geolocation": "zip_code_prefix string, lat double, lng double, "
    "outside_brazil_coord_count int",
    "orders": "order_id string, customer_unique_id string, customer_state string, "
    f"order_status string, order_purchase_ts {TS}, order_approved_ts {TS}, "
    f"order_carrier_ts {TS}, order_delivered_ts {TS}, order_estimated_ts {TS}, "
    "item_count int, distinct_seller_count int, items_price_total double, "
    "has_timestamp_anomaly boolean, has_status_date_conflict boolean, "
    "has_unknown_status boolean, has_cast_error boolean",
    "order_items": "order_id string, order_item_id int, product_id string, seller_id string, "
    f"price double, freight_value double, shipping_limit_date {TS}, "
    "has_invalid_shipping_limit boolean, has_orphan_order boolean, has_orphan_product boolean, "
    "has_orphan_seller boolean, has_negative_amount boolean, has_zero_price boolean, "
    "has_cast_error boolean",
    "order_payments": "order_id string, payment_sequential int, has_cast_error boolean",
    "order_reviews": "review_id string, order_id string, review_score int, "
    "review_creation_dt date, has_invalid_score boolean, has_review_before_purchase boolean, "
    "has_cast_error boolean",
}


def _day(n: int) -> datetime:
    return datetime(2018, 8, n, 12)


def _silver_rows() -> dict[str, list[tuple]]:
    ids = range(20)
    no = False
    return {
        "customers": [(f"c{i}", "saopaulo") for i in ids],
        "sellers": [(f"s{i}", "saopaulo") for i in ids],
        "products": [(f"p{i}", "brinquedos", "toys", no, 100, no, no) for i in ids],
        "dim_geolocation": [(f"0100{i}", -23.5, -46.6, 0) for i in ids],
        "orders": [
            (f"o{i}", f"c{i}", "SP", "delivered", _day(10), _day(10), _day(12), _day(15), _day(18))
            + (1, 1, 100.0, no, no, no, no)
            for i in ids
        ],
        "order_items": [
            (f"o{i}", 1, f"p{i}", f"s{i}", 100.0, 10.0, _day(14), no, no, no, no, no, no, no)
            for i in ids
        ],
        "order_payments": [(f"o{i}", 1, no) for i in ids],
        "order_reviews": [(f"r{i}", f"o{i}", 5, date(2018, 8, 16), no, no, no) for i in ids],
    }


def _frames(spark: Any, rows: dict[str, list[tuple]], schemas: dict[str, str]) -> dict[str, Any]:
    return {name: spark.createDataFrame(rows[name], ddl) for name, ddl in schemas.items()}


def _failed(checks: list[dict[str, object]]) -> set[str]:
    return {f"{c['target_table']}.{c['rule_name']}" for c in checks if not c["passed"]}


def test_rules_cover_every_catalog_signal() -> None:
    catalog = Path(__file__).resolve().parents[2] / "docs" / "m2" / "signal_catalog.md"
    cards = re.findall(r"^### \d+\. `(\w+)`", catalog.read_text(encoding="utf-8"), re.M)
    assert [r.name for r in SIGNAL_RULES] == cards
    assert all(r.name in GOLD_TABLE_COLUMNS[r.table] for r in SIGNAL_RULES)


def test_psi_and_reference_dates() -> None:
    assert suite.psi({"a": 50, "b": 50}, {"a": 500, "b": 500})[0] == 0
    value, _, moved = suite.psi({"a": 90, "b": 10}, {"a": 50, "b": 50})
    assert value > 0.25 and moved == 40
    assert suite.previous_month_end("2018-08-31") == "2018-07-31"
    assert suite._unsettled_events("2018-08-31", "2018-07-31") == {"fathers_day"}
    assert "black_friday" in suite._unsettled_events("2017-12-31", "2017-11-30")
    assert suite._unsettled_events("2018-08-31", "2018-08-31") == set()


def test_cli_picks_reference(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD", "POSTGRES_USER", "POSTGRES_PASSWORD"):
        monkeypatch.setenv(name, "test")
    base = ["--as-of-date", "2018-08-31", "--dataset-version"]
    main, trial = (suite.parse_args([*base, v]) for v in ("kaggle_v1", "eval_injected_v1"))
    assert (main.reference_version, main.reference_date) == ("kaggle_v1", "2018-07-31")
    assert (trial.reference_version, trial.reference_date) == ("kaggle_v1", "2018-08-31")


def test_silver_checks_catch_errors(spark: Any) -> None:
    clean = _frames(spark, _silver_rows(), SILVER_SCHEMAS)
    assert set(clean) == set(SILVER_KEYS)
    assert _failed(suite.check_silver(spark, clean, clean)) == set()

    rows = _silver_rows()
    rows["customers"].append(rows["customers"][0])  # trùng khoá
    order = list(rows["orders"][0])
    order[7] = _day(1)  # nhận hàng trước khi mua, chưa gắn cờ
    order[11] = 200.0  # tiền hàng bị nhân đôi
    rows["orders"][0] = tuple(order)
    item = list(rows["order_items"][1])
    item[7], item[6] = True, None  # đã gắn cờ nhưng nhiều hơn bản tham chiếu
    rows["order_items"][1] = tuple(item)
    assert _failed(suite.check_silver(spark, _frames(spark, rows, SILVER_SCHEMAS), clean)) == {
        "silver.customers.key_valid",
        "silver.orders.order_total_matches_items",
        "silver.orders.time_order",
        "silver.order_items.shipping_limit_out_of_window",
    }


def test_signal_checks_catch_errors(spark: Any) -> None:
    from pyspark.sql import functions as F

    silver = _frames(spark, _silver_rows(), SILVER_SCHEMAS)
    suite.check_silver(spark, silver, silver)
    clean = _frames(spark, GOLD_ROWS, GOLD_SCHEMAS)

    def failed(gold: dict[str, Any]) -> set[str]:
        checks = suite.check_signals(spark, gold, clean, "2018-08-31", "2018-08-31")
        assert len(checks) == 3 * len(SIGNAL_RULES)
        return {str(c["rule_name"]) for c in checks if not c["passed"]}

    assert failed(clean) == set()

    empty = dict(clean)
    wrong = dict(clean)
    for rule in SIGNAL_RULES:
        kind = dict(clean[rule.table].dtypes)[rule.name]
        empty[rule.table] = empty[rule.table].withColumn(rule.name, F.lit(None).cast(kind))
        bad = F.lit("sai" if kind == "string" else 9999).cast(kind)
        if rule.name in {"monetary_total", "product_recent_orders"}:
            bad = F.lit(-1).cast(kind)
        wrong[rule.table] = wrong[rule.table].withColumn(rule.name, bad)
    names = {r.name for r in SIGNAL_RULES}
    assert {f"{n}.missing" for n in names} <= failed(empty)
    assert {f"{n}.{k}" for n in names for k in ("range", "distribution")} - failed(wrong) == {
        # Mọi dòng nhận cùng một số nên vẫn rơi vào một khoảng như bản tham chiếu.
        "monetary_total.distribution",
        "product_recent_orders.distribution",
    }

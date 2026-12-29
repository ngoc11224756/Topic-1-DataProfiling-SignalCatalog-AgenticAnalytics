"""Integration test cho 15 signal Gold và DQ checks trên dữ liệu giả lập nhỏ (PySpark thật)."""

from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

pytest.importorskip("pyspark")

from src.pipeline.gold_signals import (
    GOLD_TABLE_COLUMNS,
    GOLD_TABLES,
    build_gold_signals,
    check_gold_signals,
    evaluate_gold_dq,
)

END = datetime(2018, 8, 31, 12)
ORDER_SCHEMA = (
    "order_id string, customer_unique_id string, customer_state string, order_status string, "
    "order_purchase_ts timestamp, order_carrier_ts timestamp, order_delivered_ts timestamp, "
    "order_estimated_ts timestamp, item_count int, distinct_seller_count int, "
    "items_price_total decimal(12,2), max_installments int, "
    "primary_payment_type string, has_timestamp_anomaly boolean, delivery_delay_days int"
)


def _build(
    spark: Any, orders: list[dict], reviews: list[tuple] = ()
) -> tuple[dict[str, dict], list[dict[str, object]]]:
    """orders: id, cust, ago (ngày trước mốc), delivered (ngày trước mốc), late, inst, pay, sellers."""
    o_rows, i_rows = [], []
    for o in orders:
        bought = END - timedelta(days=o["ago"])
        if "carrier_ago" in o:
            carrier_ago = o["carrier_ago"]
            carrier = END - timedelta(days=carrier_ago) if carrier_ago is not None else None
        else:
            carrier = bought + timedelta(days=1)
        done = END - timedelta(days=o["delivered"]) if o.get("delivered") is not None else None
        sellers = o.get("sellers", ["s1"])
        o_rows.append(
            (
                o["id"],
                o["cust"],
                o.get("state", "SP"),
                o.get("status", "delivered"),
                bought,
                carrier,
                done,
                bought + timedelta(days=4),
                len(sellers),
                len(set(sellers)),
                Decimal(100 * len(sellers)),
                o.get("inst", 1),
                o.get("pay", "credit_card"),
                o.get("anomaly", False),
                3 if o.get("late") else -1,
            )
        )
        i_rows += [(o["id"], k, "p1", s, Decimal(100)) for k, s in enumerate(sellers, 1)]
    silver = {
        "orders": spark.createDataFrame(o_rows, ORDER_SCHEMA),
        "order_items": spark.createDataFrame(
            i_rows,
            "order_id string, order_item_id int, product_id string, seller_id string, "
            "price decimal(12,2)",
        ),
        "order_payments": spark.createDataFrame(
            [(o["id"], o.get("pay", "credit_card"), o.get("inst", 1), Decimal(120)) for o in orders]
            + [(o["id"], "voucher", 1, Decimal(50)) for o in orders],
            "order_id string, payment_type string, payment_installments int, "
            "payment_value decimal(12,2)",
        ),
        "order_reviews": spark.createDataFrame(
            [
                (f"r{k}", oid, score, END - timedelta(days=ago), False)
                for k, (oid, score, ago) in enumerate(reviews)
            ],
            "review_id string, order_id string, review_score int, review_answer_ts timestamp, "
            "has_review_before_purchase boolean",
        ),
        "products": spark.createDataFrame(
            [("p1", "toys")], "product_id string, product_category_name_en string"
        ),
    }
    tables = build_gold_signals(spark, silver, "2018-08-31")
    for name, expected_cols in GOLD_TABLE_COLUMNS.items():
        assert tuple(tables[name].columns) == expected_cols
    _, checks = evaluate_gold_dq(spark, tables)
    check_gold_signals(spark, tables)
    data = {
        name: {r[key]: r.asDict() for r in tables[name].collect()}
        for name, (key, _) in GOLD_TABLES.items()
    }
    return data, checks


def test_customer_signals(spark: Any) -> None:
    got, _ = _build(
        spark,
        [
            {"id": "a", "cust": "ok", "ago": 40, "delivered": 30, "inst": 8},
            {"id": "b", "cust": "late", "ago": 40, "delivered": 30, "late": True, "inst": 2},
            {"id": "c", "cust": "bad", "ago": 15, "delivered": 5, "pay": "boleto"},
            {"id": "d", "cust": "new", "ago": 15, "delivered": 5},
            {"id": "e", "cust": "old", "ago": 200, "delivered": 190},
            {"id": "f", "cust": "future", "ago": 10, "delivered": -5, "late": True},
            {
                "id": "h",
                "cust": "anomaly",
                "ago": 40,
                "delivered": 30,
                "late": True,
                "anomaly": True,
            },
            {"id": "w1", "cust": "await_none", "ago": 10, "carrier_ago": None},
            {"id": "w2", "cust": "await_future", "ago": 10, "carrier_ago": -2},
            {"id": "g", "cust": "cancel", "ago": 10, "status": "canceled"},
        ],
        reviews=[("c", 1, 3), ("a", 1, -2)],  # đánh giá của "a" trả lời sau ngày mốc
    )
    customers = got["customer_signals"]
    orders = got["order_signals"]

    status = {k: v["customer_status"] for k, v in customers.items()}
    assert status == {
        "ok": "ready_to_reoffer",
        "late": "needs_care",
        "bad": "needs_care",
        "new": "wait",
        "old": "dormant",
        "anomaly": "ready_to_reoffer",  # sai thứ tự thời gian: không kết luận là trễ
        "future": "wait",  # giao sau ngày mốc: chưa được biết là trễ
        "await_none": "wait",
        "await_future": "wait",
    }
    assert customers["future"]["monetary_total"] == 0
    assert customers["ok"]["monetary_total"] == 100
    assert customers["ok"]["customer_sector"] == "toys_baby_gifts"
    assert float(customers["ok"]["last_monthly_payment"]) == 15  # 120 / 8, không cộng voucher
    assert customers["bad"]["last_monthly_payment"] is None
    assert customers["ok"]["days_since_delivery"] == 30
    assert customers["future"]["days_since_delivery"] is None
    assert customers["ok"]["last_installments"] == 8
    assert customers["late"]["last_installments"] == 2
    assert customers["bad"]["last_installments"] is None
    assert customers["new"]["last_installments"] == 1
    assert customers["ok"]["purchased_product_ids"] == ["p1"]
    assert [customers[k]["installment_preference"] for k in ("ok", "late", "bad", "new")] == [
        "cc_6plus",
        "cc_2_5x",
        "boleto",
        "cc_1x",
    ]

    assert orders["a"]["customer_unique_id"] == "ok"
    assert orders["a"]["customer_state"] == "SP"
    assert orders["a"]["order_purchase_ts"] == END - timedelta(days=40)
    assert orders["a"]["delivery_state"] == "delivered"
    assert orders["a"]["days_since_delivery"] == 30
    assert orders["a"]["order_estimated_ts"] == END - timedelta(days=36)
    assert orders["f"]["delivery_state"] == "in_transit"
    assert orders["f"]["days_since_delivery"] is None
    assert orders["w1"]["delivery_state"] == "awaiting_handover"
    assert orders["w1"]["days_since_delivery"] is None
    assert orders["w2"]["delivery_state"] == "awaiting_handover"
    assert orders["w2"]["days_since_delivery"] is None


def test_order_product_seller_signals(spark: Any) -> None:
    orders = [{"id": f"n{k}", "cust": f"n{k}", "ago": 40 + k, "delivered": 35} for k in range(20)]
    orders += [{"id": f"m{k}", "cust": f"m{k}", "ago": 5 + k, "delivered": 1} for k in range(4)]
    orders += [{"id": "two", "cust": "two", "ago": 300, "delivered": 290, "sellers": ["s1", "s2"]}]
    got, _ = _build(spark, orders, reviews=[(f"n{k}", 1 if k < 3 else 5, 30) for k in range(10)])

    assert got["order_signals"]["two"]["basket_type"] == "multi_seller"
    assert got["order_signals"]["n0"]["basket_type"] == "1_item"
    assert got["order_signals"]["n0"]["days_to_promise_at_handover"] == 3
    assert got["order_signals"]["n0"]["customer_unique_id"] == "n0"
    assert got["order_signals"]["n0"]["customer_state"] == "SP"
    assert got["order_signals"]["n0"]["delivery_state"] == "delivered"
    assert got["order_signals"]["n0"]["days_since_delivery"] == 35

    product = got["product_signals"]["p1"]
    assert product["product_recent_orders"] == 4
    assert product["product_early_bad_reviews"] == 3
    assert product["sector"] == "toys_baby_gifts"
    assert product["median_price"] == Decimal("100.00")
    assert product["main_seller_id"] == "s1"

    seller = got["seller_signals"]["s1"]
    assert float(seller["seller_order_drop"]) == pytest.approx(0.6)  # 4 đơn so với mức nền 10
    assert float(seller["seller_prior_bad_rate"]) == pytest.approx(0.3)
    assert seller["orders_30d"] == 4
    assert got["seller_signals"]["s2"]["seller_order_drop"] is None
    assert got["seller_signals"]["s2"]["orders_30d"] == 0


def test_product_median_price_and_main_seller(spark: Any) -> None:
    o_rows = [
        (
            oid,
            f"c_{oid}",
            "SP",
            "delivered",
            END - timedelta(days=ago),
            END - timedelta(days=ago - 1),
            END - timedelta(days=ago - 2),
            END - timedelta(days=ago - 5),
            1,
            1,
            price,
            1,
            "credit_card",
            False,
            -2,
        )
        for oid, ago, price in [
            ("o1", 20, Decimal("50.00")),
            ("o2", 19, Decimal("100.00")),
            ("o3", 5, Decimal("300.00")),
            ("e1", 20, Decimal("100.00")),
            ("e2", 5, Decimal("200.00")),
            ("t1", 10, Decimal("80.00")),
            ("t2", 10, Decimal("80.00")),
            ("u1", 12, Decimal("40.00")),
        ]
    ]
    i_rows = [
        ("o1", 1, "p_odd", "s_freq", Decimal("50.00")),
        ("o2", 1, "p_odd", "s_freq", Decimal("100.00")),
        ("o3", 1, "p_odd", "s_big", Decimal("300.00")),
        ("e1", 1, "p_even", "s_old", Decimal("100.00")),
        ("e2", 1, "p_even", "s_new", Decimal("200.00")),
        ("t1", 1, "p_tie", "s_a", Decimal("80.00")),
        ("t2", 1, "p_tie", "s_b", Decimal("80.00")),
        ("u1", 1, "p_unknown", "s_a", Decimal("40.00")),
    ]
    silver = {
        "orders": spark.createDataFrame(o_rows, ORDER_SCHEMA),
        "order_items": spark.createDataFrame(
            i_rows,
            "order_id string, order_item_id int, product_id string, seller_id string, "
            "price decimal(12,2)",
        ),
        "order_payments": spark.createDataFrame(
            [(row[0], "credit_card", 1, row[10]) for row in o_rows],
            "order_id string, payment_type string, payment_installments int, "
            "payment_value decimal(12,2)",
        ),
        "order_reviews": spark.createDataFrame(
            [],
            "review_id string, order_id string, review_score int, review_answer_ts timestamp, "
            "has_review_before_purchase boolean",
        ),
        "products": spark.createDataFrame(
            [
                ("p_odd", "toys"),
                ("p_even", "health_beauty"),
                ("p_tie", "auto"),
                ("p_unknown", None),
            ],
            "product_id string, product_category_name_en string",
        ),
    }

    tables = build_gold_signals(spark, silver, "2018-08-31")
    for name, expected_cols in GOLD_TABLE_COLUMNS.items():
        assert tuple(tables[name].columns) == expected_cols
    _, checks = evaluate_gold_dq(spark, tables)
    assert all(chk["passed"] for chk in checks)

    products = {r["product_id"]: r.asDict() for r in tables["product_signals"].collect()}
    assert products["p_odd"]["median_price"] == Decimal("100.00")
    assert products["p_odd"]["main_seller_id"] == "s_freq"
    assert products["p_odd"]["sector"] == "toys_baby_gifts"

    assert products["p_even"]["median_price"] == Decimal("150.00")
    assert products["p_even"]["main_seller_id"] == "s_new"
    assert products["p_even"]["sector"] == "health_beauty"

    assert products["p_tie"]["main_seller_id"] == "s_b"
    assert products["p_unknown"]["category"] == "unknown"
    assert products["p_unknown"]["sector"] == "unknown"

    by_rule = {(chk["target_table"], chk["rule_name"]): chk for chk in checks}
    assert by_rule[("gold.customer_signals", "unknown_sector_share")]["failed_row_count"] == 1
    assert by_rule[("gold.product_signals", "unknown_category_share")]["failed_row_count"] == 1


def test_early_bad_reviews_needs_ten_reviews(spark: Any) -> None:
    orders = [{"id": f"n{k}", "cust": f"n{k}", "ago": 40 + k, "delivered": 35} for k in range(12)]
    got, _ = _build(spark, orders, reviews=[(f"n{k}", 1, 30) for k in range(9)])
    assert got["product_signals"]["p1"]["product_early_bad_reviews"] is None
    assert got["seller_signals"]["s1"]["seller_prior_bad_rate"] is None


def test_region_late_risk_uses_only_earlier_deliveries(
    spark: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("src.pipeline.gold_signals.MIN_LATE_HISTORY", 4)
    old = [
        {
            "id": f"{st}{k}",
            "cust": f"{st}{k}",
            "ago": 90,
            "delivered": 80,
            "state": st,
            "late": st == "AL",
        }
        for st in ("AL", "SP")
        for k in range(3)
    ]
    new = [{"id": st, "cust": st, "ago": 2, "state": st, "late": True} for st in ("AL", "SP")]
    got, _ = _build(spark, old + new)
    orders = got["order_signals"]
    assert orders["AL"]["region_late_risk"] == "high_risk"
    assert orders["SP"]["region_late_risk"] == "low_risk"
    assert orders["AL0"]["region_late_risk"] is None  # chưa có đơn nào giao trước đó


def test_evaluate_gold_dq_expected_checks(spark: Any) -> None:
    _, checks = _build(
        spark,
        [{"id": "o1", "cust": "c1", "ago": 40, "delivered": 30, "inst": 3}],
    )
    expected_keys = {
        "rule_name",
        "target_table",
        "severity",
        "passed",
        "failed_row_count",
        "details",
    }
    assert checks
    for chk in checks:
        assert set(chk.keys()) == expected_keys
        assert chk["passed"] is True

    by_pair = {(chk["target_table"], chk["rule_name"]): chk for chk in checks}
    for table in GOLD_TABLES:
        target = f"gold.{table}"
        for rule in ("non_empty_table", "null_primary_key", "pk_unique", "value_range_valid"):
            assert by_pair[(target, rule)]["severity"] == "P0"
    for table in ("customer_signals", "order_signals", "product_signals"):
        assert by_pair[(f"gold.{table}", "enum_domain_valid")]["severity"] == "P0"
    assert ("gold.seller_signals", "enum_domain_valid") not in by_pair

    for target, rule in (
        ("gold.customer_signals", "monetary_reconcile_silver"),
        ("gold.order_signals", "orders_customer_fk_coverage"),
        ("gold.product_signals", "products_main_seller_fk_coverage"),
    ):
        assert by_pair[(target, rule)]["severity"] == "P0"

    for target, rule in (
        ("gold.customer_signals", "unknown_sector_share"),
        ("gold.product_signals", "unknown_category_share"),
    ):
        assert by_pair[(target, rule)]["severity"] == "P1"
        assert by_pair[(target, rule)]["passed"] is True

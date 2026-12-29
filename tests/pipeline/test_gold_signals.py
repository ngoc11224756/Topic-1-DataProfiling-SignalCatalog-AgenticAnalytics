"""Integration test cho 15 signal Gold trên dữ liệu giả lập nhỏ (chạy PySpark thật)."""

from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

pytest.importorskip("pyspark")

from src.pipeline.gold_signals import GOLD_TABLES, build_gold_signals, check_gold_signals

END = datetime(2018, 8, 31, 12)
ORDER_SCHEMA = (
    "order_id string, customer_unique_id string, customer_state string, order_status string, "
    "order_purchase_ts timestamp, order_carrier_ts timestamp, order_delivered_ts timestamp, "
    "order_estimated_ts timestamp, item_count int, distinct_seller_count int, "
    "items_price_total decimal(12,2), payment_total decimal(12,2), max_installments int, "
    "primary_payment_type string, has_timestamp_anomaly boolean, is_delivered_late boolean"
)


def _build(spark: Any, orders: list[dict], reviews: list[tuple] = ()) -> dict[str, dict]:
    """orders: id, cust, ago (ngày trước mốc), delivered (ngày trước mốc), late, inst, pay, sellers."""
    o_rows, i_rows = [], []
    for o in orders:
        bought = END - timedelta(days=o["ago"])
        done = END - timedelta(days=o["delivered"]) if o.get("delivered") is not None else None
        sellers = o.get("sellers", ["s1"])
        o_rows.append(
            (o["id"], o["cust"], "SP", o.get("status", "delivered"), bought,
             bought + timedelta(days=1), done, bought + timedelta(days=4), len(sellers),
             len(set(sellers)), Decimal(100 * len(sellers)), Decimal(120), o.get("inst", 1),
             o.get("pay", "credit_card"), False, o.get("late", False))
        )  # fmt: skip
        i_rows += [(o["id"], k, "p1", s, Decimal(100)) for k, s in enumerate(sellers, 1)]
    silver = {
        "orders": spark.createDataFrame(o_rows, ORDER_SCHEMA),
        "order_items": spark.createDataFrame(
            i_rows,
            "order_id string, order_item_id int, product_id string, seller_id string, "
            "price decimal(12,2)",
        ),
        "order_reviews": spark.createDataFrame(
            [(f"r{k}", oid, score, END - timedelta(days=ago), False)
             for k, (oid, score, ago) in enumerate(reviews)],
            "review_id string, order_id string, review_score int, review_answer_ts timestamp, "
            "has_review_before_purchase boolean",
        ),
        "products": spark.createDataFrame(
            [("p1", "toys")], "product_id string, product_category_name_en string"
        ),
    }  # fmt: skip
    tables = build_gold_signals(spark, silver, "2018-08-31")
    check_gold_signals(spark, tables)
    return {
        name: {r[key]: r.asDict() for r in tables[name].collect()}
        for name, (key, _) in GOLD_TABLES.items()
    }


def test_customer_signals(spark: Any) -> None:
    got = _build(
        spark,
        [
            {"id": "a", "cust": "ok", "ago": 40, "delivered": 30, "inst": 8},
            {"id": "b", "cust": "late", "ago": 40, "delivered": 30, "late": True, "inst": 2},
            {"id": "c", "cust": "bad", "ago": 15, "delivered": 5, "pay": "boleto"},
            {"id": "d", "cust": "new", "ago": 15, "delivered": 5},
            {"id": "e", "cust": "old", "ago": 200, "delivered": 190},
            {"id": "f", "cust": "future", "ago": 10, "delivered": -5, "late": True},
            {"id": "g", "cust": "cancel", "ago": 10, "status": "canceled"},
        ],
        reviews=[("c", 1, 3), ("a", 1, -2)],  # đánh giá của "a" trả lời sau ngày mốc
    )["customer_signals"]

    status = {k: v["customer_status"] for k, v in got.items()}
    assert status == {
        "ok": "moi_lai",
        "late": "can_cham_soc",
        "bad": "can_cham_soc",
        "new": "cho",
        "old": "da_lau",
        "future": "cho",  # giao sau ngày mốc: chưa được biết là trễ
    }
    assert got["future"]["monetary_total"] == 0
    assert got["ok"]["monetary_total"] == 100
    assert got["ok"]["customer_sector"] == "me_be_thu_cung"
    assert float(got["ok"]["last_monthly_payment"]) == 15
    assert [got[k]["installment_preference"] for k in ("ok", "late", "bad", "new")] == [
        "gop_dai",
        "gop_ngan",
        "boleto",
        "tra_mot_lan",
    ]


def test_order_product_seller_signals(spark: Any) -> None:
    orders = [{"id": f"n{k}", "cust": f"n{k}", "ago": 40 + k, "delivered": 35} for k in range(20)]
    orders += [{"id": f"m{k}", "cust": f"m{k}", "ago": 5 + k, "delivered": 1} for k in range(4)]
    orders += [{"id": "two", "cust": "two", "ago": 300, "delivered": 290, "sellers": ["s1", "s2"]}]
    got = _build(spark, orders, reviews=[(f"n{k}", 1 if k < 3 else 5, 30) for k in range(10)])

    assert got["order_signals"]["two"]["basket_type"] == "nhieu_nguoi_ban"
    assert got["order_signals"]["n0"]["basket_type"] == "mot_mon"
    assert got["order_signals"]["n0"]["days_to_promise_at_handover"] == 3
    product = got["product_signals"]["p1"]
    assert product["product_recent_orders"] == 4
    assert product["product_early_bad_reviews"] == 3
    seller = got["seller_signals"]["s1"]
    assert float(seller["seller_order_drop"]) == pytest.approx(0.6)  # 4 đơn so với mức nền 10
    assert float(seller["seller_prior_bad_rate"]) == pytest.approx(0.3)
    assert got["seller_signals"]["s2"]["seller_order_drop"] is None

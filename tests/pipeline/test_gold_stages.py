"""Chèn lỗi vào từng khúc của Gold và kiểm tra lỗi được chỉ đúng chỗ (PySpark thật)."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

pytest.importorskip("pyspark")

from src.common.step_trace import StepTracer
from src.pipeline import gold_signals
from src.pipeline.gold_stages import COMPONENTS, check_input, check_input_money

ORDERS = [
    {"id": "o1", "cust": "c1", "ago": 40, "delivered": 30},
    {"id": "o2", "cust": "c2", "ago": 20, "delivered": 10, "sellers": ["s1", "s2"]},
    {"id": "o3", "cust": "c2", "ago": 5},
]


def _build(spark: Any, silver: dict[str, Any], **kw: Any) -> tuple[dict[str, Any], StepTracer]:
    tracer = StepTracer("test")
    try:
        tables, _ = gold_signals._build_gold_signals_with_base(
            spark, silver, "2018-08-31", cache_base=True, tracer=tracer, **kw
        )
    except ValueError:
        return {}, tracer
    return tables, tracer


def test_staged_build_gives_same_tables(
    spark: Any, make_gold_silver: Callable[..., dict[str, Any]]
) -> None:
    silver = make_gold_silver(ORDERS)
    checks: list[dict[str, object]] = []
    staged, tracer = _build(spark, silver, checks_out=checks)
    plain = gold_signals.build_gold_signals(spark, silver, "2018-08-31")
    for table, df in plain.items():
        assert sorted(map(str, staged[table].collect())) == sorted(map(str, df.collect()))
    assert all(chk["passed"] for chk in checks)
    n_components = sum(map(len, COMPONENTS.values()))
    assert [s.phase for s in tracer.steps].count("compute") == n_components + 3
    assert [s.phase for s in tracer.steps].count("merge") == len(COMPONENTS)


@pytest.mark.parametrize(
    ("table", "old", "new", "phase", "step"),
    [
        (  # một phần tính ra hai dòng cho mỗi khách
            "customer_signals",
            "FROM o GROUP BY customer_unique_id\n    ),\n    sector",
            "FROM o GROUP BY customer_unique_id, order_id\n    ),\n    sector",
            "compute",
            "customer_signals.money",
        ),
        (  # các phần đúng nhưng gộp làm mất dòng
            "seller_signals",
            "LEFT JOIN bad b USING (seller_id)",
            "JOIN bad b USING (seller_id)",
            "merge",
            "seller_signals",
        ),
    ],
)
def test_error_points_to_the_right_stage(
    spark: Any,
    make_gold_silver: Callable[..., dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
    table: str,
    old: str,
    new: str,
    phase: str,
    step: str,
) -> None:
    broken = gold_signals.SIGNAL_SQL[table].replace(old, new)
    assert broken != gold_signals.SIGNAL_SQL[table]
    monkeypatch.setitem(gold_signals.SIGNAL_SQL, table, broken)
    _, tracer = _build(spark, make_gold_silver(ORDERS))
    failed = tracer.failed_step
    assert failed is not None and (failed.phase, failed.name) == (phase, step)


def test_input_checks_find_bad_data(
    make_gold_silver: Callable[..., dict[str, Any]],
) -> None:
    silver = make_gold_silver(ORDERS)
    for table, df in silver.items():
        if table not in {"order_reviews", "order_payments"}:  # dữ liệu giả thiếu cột khoá
            assert all(chk["passed"] for chk in check_input(df, table)[1])
    assert check_input_money(silver)[0]["passed"] is True

    items = silver["order_items"]
    doubled = items.union(items.where("order_id = 'o1'"))
    failed = {c["rule_name"]: c for c in check_input(doubled, "order_items")[1] if not c["passed"]}
    assert set(failed) == {"input_key_unique"}
    assert "o1/1" in str(failed["input_key_unique"]["details"])
    money = check_input_money({**silver, "order_items": doubled})[0]
    assert money["passed"] is False and "o1" in str(money["details"])

"""Kiểm tra Gold theo từng khúc: đầu vào Silver, tính từng phần, gộp bảng, lưu PostgreSQL.

Đầu vào được kiểm tra trước khi tính, nên biết kết quả sai là do dữ liệu hay do tính toán. Câu SQL
của mỗi bảng Gold gồm các phần tính riêng (CTE), sau dòng `MERGE_MARKER` mới gộp lại. Mỗi phần được
tính và kiểm tra trước khi gộp.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from src.common.db import make_dq_check

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

MERGE_MARKER = "-- [GỘP BẢNG]"


@dataclass(frozen=True)
class Component:
    """Một phần tính riêng. `complete`: phải có đủ mọi đối tượng, thiếu thì gộp sẽ mất dòng."""

    name: str
    key: tuple[str, ...]
    complete: bool = False


@dataclass(frozen=True)
class SignalTotal:
    """Tổng của một signal: `before` tính từ các phần trước khi gộp, `after` tính trên bảng Gold.

    `after` chạy được trên cả Spark và PostgreSQL nên dùng lại để kiểm tra lúc lưu.
    """

    signal: str
    before: str
    after: str


# Khoá và các cột mà signal bắt buộc phải có ở từng bảng Silver.
INPUT_RULES: dict[str, tuple[tuple[str, ...], str]] = {
    "orders": (
        ("order_id",),
        "customer_unique_id IS NULL OR order_purchase_ts IS NULL OR order_estimated_ts IS NULL "
        "OR order_status IS NULL",
    ),
    "order_items": (
        ("order_id", "order_item_id"),
        "product_id IS NULL OR seller_id IS NULL OR price IS NULL OR price < 0",
    ),
    "order_payments": (
        ("order_id", "payment_sequential"),
        "payment_type IS NULL OR payment_value IS NULL OR payment_value < 0",
    ),
    "order_reviews": (("review_id", "order_id"), "review_answer_ts IS NULL"),
    "products": (("product_id",), "FALSE"),
}
SAMPLE_SIZE = 5

ENTITY_COUNT_SQL: dict[str, str] = {
    "customer_signals": "SELECT COUNT(DISTINCT customer_unique_id) FROM g_orders",
    "order_signals": "SELECT COUNT(*) FROM g_orders",
    "product_signals": "SELECT COUNT(DISTINCT product_id) FROM g_items",
    "seller_signals": "SELECT COUNT(DISTINCT seller_id) FROM g_items",
}

COMPONENTS: dict[str, tuple[Component, ...]] = {
    "customer_signals": (
        Component("money", ("customer_unique_id",), complete=True),
        Component("sector", ("customer_unique_id",), complete=True),
        Component("pay", ("customer_unique_id",), complete=True),
        Component("last_order", ("customer_unique_id",), complete=True),
        Component("card", ("order_id",)),
        Component("bought", ("customer_unique_id",), complete=True),
    ),
    "order_signals": (
        Component("overall", ("m",)),
        Component("risk", ("m", "customer_state")),
    ),
    "product_signals": (
        Component("cnt", ("product_id",), complete=True),
        Component("prod", ("product_id",), complete=True),
        Component("main_seller", ("product_id",)),
        Component("top5", ("product_id",)),
        Component("cat_growth", ("cat",)),
        Component("season", ("cat",)),
        Component("early", ("product_id",)),
    ),
    "seller_signals": (
        Component("cnt", ("seller_id",), complete=True),
        Component("bad", ("seller_id",)),
    ),
}

# `{tên phần}` được thay bằng view của phần đó.
SIGNAL_TOTALS: dict[str, tuple[SignalTotal, ...]] = {
    "customer_signals": (
        SignalTotal(
            "monetary_total", "SELECT SUM(monetary_total) FROM {money}", "SUM(monetary_total)"
        ),
        SignalTotal(
            "customer_sector",
            "SELECT COUNT(customer_sector) FROM {sector}",
            "COUNT(customer_sector)",
        ),
        SignalTotal(
            "installment_preference",
            "SELECT COUNT(installment_preference) FROM {pay}",
            "COUNT(installment_preference)",
        ),
        SignalTotal(
            "customer_status",
            "SELECT COUNT(*) FROM {last_order} WHERE days_since_delivery > 60",
            "COUNT(CASE WHEN customer_status = 'dormant' THEN 1 END)",
        ),
    ),
    "order_signals": (
        SignalTotal(
            "basket_type",
            "SELECT COUNT(*) FROM g_orders WHERE distinct_seller_count >= 2",
            "COUNT(CASE WHEN basket_type = 'multi_seller' THEN 1 END)",
        ),
        SignalTotal(
            "region_late_risk",
            "SELECT COUNT(*) FROM g_orders WHERE date_trunc('MONTH', order_purchase_ts) IN "
            "(SELECT m FROM {overall})",
            "COUNT(region_late_risk)",
        ),
        SignalTotal(
            "days_to_promise_at_handover",
            "SELECT COUNT(*) FROM g_orders WHERE NOT has_timestamp_anomaly "
            "AND carrier_ts IS NOT NULL AND order_estimated_ts IS NOT NULL",
            "COUNT(days_to_promise_at_handover)",
        ),
    ),
    "product_signals": (
        SignalTotal(
            "product_recent_orders", "SELECT SUM(n28) FROM {cnt}", "SUM(product_recent_orders)"
        ),
        SignalTotal("product_growth", "SELECT COUNT(*) FROM {top5}", "COUNT(product_growth)"),
        SignalTotal(
            "category_growth",
            "SELECT COUNT(*) FROM {prod} WHERE cat IN (SELECT cat FROM {cat_growth})",
            "COUNT(category_growth)",
        ),
        SignalTotal(
            "category_season",
            "SELECT COUNT(*) FROM {prod} WHERE cat IN (SELECT cat FROM {season})",
            "COUNT(category_season)",
        ),
        SignalTotal(
            "product_early_bad_reviews",
            "SELECT SUM(n_bad) FROM {early}",
            "SUM(product_early_bad_reviews)",
        ),
    ),
    "seller_signals": (
        SignalTotal(
            "seller_order_drop",
            "SELECT COUNT(*) FROM {cnt} WHERE base30 >= 5",
            "COUNT(seller_order_drop)",
        ),
        SignalTotal(
            "seller_first_30d_orders",
            "SELECT SUM(d30) FROM {cnt}",
            "SUM(seller_first_30d_orders)",
        ),
        SignalTotal(
            "seller_prior_bad_rate", "SELECT COUNT(*) FROM {bad}", "COUNT(seller_prior_bad_rate)"
        ),
    ),
}


def split_signal_sql(sql_text: str) -> tuple[str, str]:
    """Tách câu SQL thành (các phần tính riêng, câu gộp cuối)."""
    parts = sql_text.split(MERGE_MARKER)
    if len(parts) != 2:
        raise ValueError(f"Signal SQL must contain exactly one {MERGE_MARKER!r} line.")
    return parts[0], parts[1]


def component_view(table: str, component: str) -> str:
    return f"gc_{table}_{component}"


def merge_sql(table: str, final_select: str) -> str:
    """Câu gộp đọc từ các phần đã tính xong thay vì tính lại."""
    ctes = ", ".join(
        f"{c.name} AS (SELECT * FROM {component_view(table, c.name)})" for c in COMPONENTS[table]
    )
    return f"WITH {ctes} {final_select}"


def as_number(value: Any) -> Decimal:
    return Decimal(str(value)) if value is not None else Decimal(0)


def _sample_keys(df: DataFrame, key: Sequence[str], condition: str | None = None) -> str:
    """Vài khoá bị lỗi để tra lại: dòng thoả `condition`, hoặc khoá trống, trùng."""
    if condition is None:
        rows = df.groupBy(*key).count()
        condition = "count > 1 OR " + " OR ".join(f"{k} IS NULL" for k in key)
    else:
        rows = df
    picked = rows.where(condition).select(*key).limit(SAMPLE_SIZE).collect()
    return "; ".join("/".join(str(value) for value in row) for row in picked)


def check_input(df: DataFrame, table: str) -> tuple[int, list[dict[str, object]]]:
    """Kiểm tra một bảng Silver trước khi tính signal. Sai ở đây là lỗi dữ liệu."""
    key, bad_condition = INPUT_RULES[table]
    row = df.selectExpr(
        "COUNT(*) AS n",
        f"COUNT(DISTINCT {', '.join(key)}) AS n_key",
        f"COUNT(CASE WHEN {bad_condition} THEN 1 END) AS n_bad",
    ).first()
    n, n_bad = int(row["n"]), int(row["n_bad"])
    n_dup = n - int(row["n_key"])
    target = f"silver.{table}"
    dup_sample = f" Examples: {_sample_keys(df, key)}." if n_dup else ""
    bad_sample = f" Examples: {_sample_keys(df, key, bad_condition)}." if n_bad else ""
    return n, [
        make_dq_check("input_not_empty", target, "P0", n > 0, int(n == 0), f"{n} row(s)."),
        make_dq_check(
            "input_key_unique",
            target,
            "P0",
            n_dup == 0,
            n_dup,
            f"{n_dup} NULL or duplicate key(s) on ({', '.join(key)}).{dup_sample}",
        ),
        make_dq_check(
            "input_values_valid",
            target,
            "P0",
            n_bad == 0,
            n_bad,
            f"{n_bad} row(s) with a missing or negative required value.{bad_sample}",
        ),
    ]


def check_input_money(silver: Mapping[str, DataFrame]) -> list[dict[str, object]]:
    """Tiền hàng ghi ở đơn phải bằng tổng giá các món, nếu không doanh thu sẽ sai từ đầu vào."""
    items = silver["order_items"].groupBy("order_id").agg({"price": "sum"})
    wrong = (
        silver["orders"]
        .where("item_count > 0")
        .join(items, "order_id", "left")
        .where("NOT (items_price_total <=> `sum(price)`)")
    )
    n = wrong.count()
    sample = f" Examples: {_sample_keys(wrong, ('order_id',), 'TRUE')}." if n else ""
    return [
        make_dq_check(
            "input_money_match",
            "silver.orders",
            "P0",
            n == 0,
            n,
            f"{n} order(s) whose total differs from the sum of item prices.{sample}",
        )
    ]


def check_component(
    df: DataFrame, table: str, component: Component, entity_count: int
) -> tuple[int, list[dict[str, object]]]:
    """Kiểm tra một phần ngay sau khi tính: khoá không trống, không trùng và đủ đối tượng."""
    keys = ", ".join(component.key)
    null_cond = " OR ".join(f"{k} IS NULL" for k in component.key)
    row = df.selectExpr(
        "COUNT(*) AS n",
        f"COUNT(DISTINCT {keys}) AS n_key",
        f"COUNT(CASE WHEN {null_cond} THEN 1 END) AS n_null",
    ).first()
    n, n_null = int(row["n"]), int(row["n_null"])
    n_bad = n - int(row["n_key"])
    target = f"{table}.{component.name}"
    sample = f" Examples: {_sample_keys(df, component.key)}." if n_bad else ""
    checks = [
        make_dq_check(
            "component_key_unique",
            target,
            "P0",
            n_bad == 0,
            n_bad,
            f"{n} row(s), {n_null} NULL and {n_bad - n_null} duplicate key(s) on ({keys}).{sample}",
        )
    ]
    if component.complete:
        missing = abs(entity_count - n)
        checks.append(
            make_dq_check(
                "component_complete",
                target,
                "P0",
                missing == 0,
                missing,
                f"rows={n}, expected={entity_count}.",
            )
        )
    return n, checks


def signal_totals_after(df: DataFrame, table: str) -> dict[str, Decimal]:
    row = df.selectExpr(*(f"{t.after} AS {t.signal}" for t in SIGNAL_TOTALS[table])).first()
    return {t.signal: as_number(row[t.signal]) for t in SIGNAL_TOTALS[table]}


def check_merge(
    spark: SparkSession, df: DataFrame, table: str, entity_count: int
) -> tuple[int, dict[str, Decimal], list[dict[str, object]]]:
    """Kiểm tra bảng sau khi gộp: đủ dòng và tổng từng signal bằng tổng trước khi gộp."""
    n = df.count()
    target = f"gold.{table}"
    checks = [
        make_dq_check(
            "merge_row_count",
            target,
            "P0",
            n == entity_count,
            abs(n - entity_count),
            f"rows after merge={n}, expected={entity_count}.",
        )
    ]
    views = {c.name: component_view(table, c.name) for c in COMPONENTS[table]}
    before_sql = ", ".join(
        f"({t.before.format(**views)}) AS {t.signal}" for t in SIGNAL_TOTALS[table]
    )
    before = spark.sql(f"SELECT {before_sql}").first()
    after = signal_totals_after(df, table)
    expected = {signal: as_number(before[signal]) for signal in after}
    checks.append(compare_totals("merge_keeps_signals", target, expected, after))
    return n, after, checks


def compare_totals(
    rule_name: str,
    target: str,
    expected: Mapping[str, Decimal],
    actual: Mapping[str, Decimal],
) -> dict[str, object]:
    wrong = [
        f"{signal}: expected={value}, actual={actual.get(signal)}"
        for signal, value in expected.items()
        if actual.get(signal) != value
    ]
    details = "; ".join(wrong) if wrong else f"{len(expected)} signal total(s) match."
    return make_dq_check(rule_name, target, "P0", not wrong, len(wrong), details)

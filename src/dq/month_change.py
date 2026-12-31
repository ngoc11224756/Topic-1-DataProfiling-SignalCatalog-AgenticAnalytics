"""So snapshot Gold mới với các tháng trước và cảnh báo khi có số tăng hoặc giảm bất thường.

- Mức lệch của một tháng: so với trung vị 3 tháng liền trước.
- Ngưỡng: mức lệch lớn nhất của 6 tháng bình thường gần nhất, tự tính lại mỗi tháng.
- Cảnh báo ở mức P1, không dừng pipeline: tháng khác thường có thể là thật, như Black Friday.

Cách chọn các con số trên: `docs/m3/month_change.md`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from statistics import median
from typing import TYPE_CHECKING

from src.common.config import Settings
from src.common.db import get_connection, make_dq_check
from src.common.logging_utils import get_logger
from src.common.step_trace import StepTracer

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = get_logger(__name__)

BASE_MONTHS = 3
THRESHOLD_MONTHS = 6
MIN_THRESHOLD_MONTHS = 3
MIN_ENTITIES = 20  # ít hơn 20 đối tượng thì số trung bình chưa đáng tin
EVENT_MONTHS = frozenset({(2017, 11)})  # Black Friday: vẫn so, nhưng không dùng để đặt ngưỡng


@dataclass(frozen=True)
class Metric:
    """Một số theo dõi mỗi tháng.

    `is_share`: tỷ lệ, lệch tính bằng điểm phần trăm; ngược lại tính bằng % so với các tháng trước.
    `alert=False`: chỉ lưu để xem.
    """

    name: str
    target: str
    is_share: bool
    alert: bool = True


METRICS: tuple[Metric, ...] = (
    Metric("days_to_promise_at_handover", "gold.order_signals", False),
    Metric("basket_type", "gold.order_signals", True),
    Metric("customer_sector", "gold.customer_signals", True),
    Metric("installment_preference", "gold.customer_signals", True),
    Metric("product_recent_orders", "gold.product_signals", False),
    Metric("product_early_bad_reviews", "gold.product_signals", True),
    Metric("seller_first_30d_orders", "gold.seller_signals", False),
    Metric("seller_prior_bad_rate", "gold.seller_signals", True),
    Metric("platform_orders", "silver.orders", False),
    Metric("platform_revenue", "silver.orders", False),
    Metric("platform_active_sellers", "silver.order_items", False),
    Metric("platform_sold_products", "silver.order_items", False),
    Metric("monetary_total", "gold.customer_signals", False, alert=False),
    Metric("customer_status", "gold.customer_signals", True, alert=False),
    Metric("region_late_risk", "gold.order_signals", True, alert=False),
    Metric("product_growth", "gold.product_signals", True, alert=False),
    Metric("category_growth", "gold.product_signals", True, alert=False),
    Metric("category_season", "gold.product_signals", True, alert=False),
    Metric("seller_order_drop", "gold.seller_signals", True, alert=False),
    Metric("platform_late_rate", "silver.orders", True, alert=False),
    Metric("platform_bad_review_rate", "silver.order_reviews", True, alert=False),
)

# Một số cho mỗi tháng. Số dưới `MIN_ENTITIES` đối tượng thì trả NULL và không lưu.
VALUE_SQL: dict[str, str] = {
    "days_to_promise_at_handover": "SELECT AVG(days_to_promise_at_handover) FROM m_orders",
    "product_recent_orders": "SELECT SUM(product_recent_orders) FROM m_product_signals",
    "product_early_bad_reviews": (
        "SELECT CASE WHEN COUNT(product_early_bad_reviews) >= {min_entities} "
        "THEN AVG(product_early_bad_reviews) / 10 END FROM m_product_signals"
    ),
    # Chỉ tính người bán vừa xong 30 ngày đầu trong tháng này, để mỗi tháng là một nhóm mới.
    "seller_first_30d_orders": (
        "SELECT AVG(seller_first_30d_orders) FROM m_seller_signals "
        "WHERE seller_age_days >= 30 AND seller_age_days < 60"
    ),
    "seller_prior_bad_rate": (
        "SELECT CASE WHEN COUNT(seller_prior_bad_rate) >= {min_entities} "
        "THEN AVG(seller_prior_bad_rate) END FROM m_seller_signals"
    ),
    "platform_orders": "SELECT COUNT(*) FROM g_orders WHERE order_purchase_ts >= {t0} - {month}",
    "platform_revenue": (
        "SELECT SUM(items_price_total) FROM g_orders WHERE order_purchase_ts >= {t0} - {month}"
    ),
    "platform_active_sellers": (
        "SELECT COUNT(DISTINCT seller_id) FROM g_items WHERE order_purchase_ts >= {t0} - {month}"
    ),
    "platform_sold_products": (
        "SELECT COUNT(DISTINCT product_id) FROM g_items WHERE order_purchase_ts >= {t0} - {month}"
    ),
    "monetary_total": "SELECT SUM(monetary_total) FROM m_customer_signals",
    "category_season": "SELECT COUNT(category_season) / COUNT(*) FROM m_product_signals",
    "seller_order_drop": (
        "SELECT CASE WHEN COUNT(seller_order_drop) >= {min_entities} THEN "
        "COUNT(CASE WHEN seller_order_drop >= 0.5 THEN 1 END) / COUNT(seller_order_drop) END "
        "FROM m_seller_signals"
    ),
    "platform_late_rate": (
        "SELECT AVG(CAST(is_late AS INT)) FROM g_orders WHERE delivered_ts >= {t0} - {month}"
    ),
    "platform_bad_review_rate": (
        "SELECT AVG(r.is_bad) FROM g_reviews r JOIN g_orders USING (order_id) "
        "WHERE r.answer_ts >= {t0} - {month}"
    ),
}
# Tỷ lệ từng nhãn của các signal dạng nhãn.
LABEL_VIEWS: dict[str, str] = {
    "basket_type": "m_orders",
    "region_late_risk": "m_orders",
    "customer_sector": "m_customer_signals",
    "installment_preference": "m_customer_signals",
    "customer_status": "m_customer_signals",
    "product_growth": "m_product_signals",
    "category_growth": "m_product_signals",
}

Snapshot = Mapping[
    str, Mapping[str, float]
]  # số theo dõi -> nhãn ('' nếu chỉ có một số) -> giá trị


def month_ends(as_of_date: str, months: int) -> list[str]:
    """`months` ngày cuối tháng ngay trước tháng của `as_of_date`, từ cũ tới mới."""
    if months < 0:
        raise ValueError(f"months must be >= 0, got {months}")
    result = []
    day = date.fromisoformat(as_of_date)
    for _ in range(months):
        day = day.replace(day=1) - timedelta(days=1)
        result.append(day.isoformat())
    return result[::-1]


def compute_metrics(
    spark: SparkSession, tables: Mapping[str, DataFrame], as_of: date
) -> dict[str, dict[str, float]]:
    """Tính các số của tháng từ 4 bảng Gold và các view `g_*` của bước tính signal."""
    params = {
        "t0": f"(TIMESTAMP '{as_of}' + INTERVAL 1 DAY)",
        "month": "INTERVAL 30 DAYS",
        "min_entities": MIN_ENTITIES,
    }
    for table, df in tables.items():
        df.createOrReplaceTempView(f"m_{table}")
    recent = "order_purchase_ts >= {t0} - {month}".format(**params)
    tables["order_signals"].where(recent).createOrReplaceTempView("m_orders")

    columns = ", ".join(f"({q.format(**params)}) AS {name}" for name, q in VALUE_SQL.items())
    row = spark.sql(f"SELECT {columns}").first()
    values = {name: {"": float(row[name])} for name in VALUE_SQL if row[name] is not None}
    for name, view in LABEL_VIEWS.items():
        counts = {
            r["label"]: r["n"]
            for r in spark.sql(
                f"SELECT {name} AS label, COUNT(*) AS n FROM {view} "
                f"WHERE {name} IS NOT NULL GROUP BY {name}"
            ).collect()
        }
        total = sum(counts.values())
        if total:
            values[name] = {label: n / total for label, n in counts.items()}
    return values


def _month(day: date) -> int:
    return day.year * 12 + day.month


def _monthly_values(metric: Metric, snapshots: Mapping[int, Snapshot]) -> dict[int, dict]:
    """Giá trị đem so của từng tháng; `monetary_total` cộng dồn nên lấy phần tăng thêm."""
    series = {m: dict(snap[metric.name]) for m, snap in snapshots.items() if metric.name in snap}
    if metric.name != "monetary_total":
        return series
    return {m: {"": v[""] - series[m - 1][""]} for m, v in series.items() if m - 1 in series}


def _deviation(metric: Metric, series: Mapping[int, dict], month: int) -> tuple | None:
    """(mức lệch, nhãn lệch nhất, giá trị, trung vị 3 tháng trước), None nếu chưa đủ 3 tháng."""
    past = [series.get(month - k) for k in range(1, BASE_MONTHS + 1)]
    if month not in series or any(p is None for p in past):
        return None
    current = series[month]
    result = None
    for label in sorted({*current, *(key for p in past for key in p)}):
        value = current.get(label, 0.0)
        base = median(p.get(label, 0.0) for p in past)
        if not metric.is_share and base == 0:
            return None
        diff = value - base if metric.is_share else value / base - 1
        if result is None or abs(diff) > abs(result[0]):
            result = (diff, label, value, base)
    return result


def check_month_change(
    current: Snapshot, as_of: date, history: Mapping[date, Snapshot]
) -> list[dict[str, object]]:
    """So từng số của snapshot mới với các tháng trước; mỗi tháng lấy snapshot muộn nhất."""
    month = _month(as_of)
    snapshots = {_month(d): history[d] for d in sorted(history) if _month(d) < month}
    snapshots[month] = current
    events = {year * 12 + m for year, m in EVENT_MONTHS}

    checks = []
    for metric in METRICS:
        if not metric.alert:
            continue
        rule = f"month_change_{metric.name}"
        series = _monthly_values(metric, snapshots)
        now = _deviation(metric, series, month)
        past = [
            abs(dev[0])
            for m in sorted(series)
            if m < month and m not in events and (dev := _deviation(metric, series, m))
        ][-THRESHOLD_MONTHS:]
        if now is None or len(past) < MIN_THRESHOLD_MONTHS:
            text = "Not compared: not enough earlier months."
            checks.append(make_dq_check(rule, metric.target, "P1", True, 0, text))
            continue
        diff, label, value, base = now
        limit = max(past)
        unit = " points" if metric.is_share else "%"
        number = "{:.1%}" if metric.is_share else "{:,.1f}"
        text = (
            f"{label + ': ' if label else ''}{number.format(value)} vs "
            f"{number.format(base)} (median of {BASE_MONTHS} months), "
            f"change {diff * 100:+.2f}{unit}, limit {limit * 100:.2f}{unit}."
        )
        passed = abs(diff) <= limit
        checks.append(make_dq_check(rule, metric.target, "P1", passed, int(not passed), text))
    return checks


def _load_history(settings: Settings, dataset_version: str, as_of: date) -> dict[date, dict]:
    history: dict[date, dict] = {}
    with get_connection(settings) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT as_of_date, metric, label, value FROM dq.snapshot_metrics "
            "WHERE dataset_version = %s AND as_of_date < %s",
            (dataset_version, as_of),
        )
        for day, metric, label, value in cur.fetchall():
            history.setdefault(day, {}).setdefault(metric, {})[label] = value
    return history


def _save_metrics(
    settings: Settings, dataset_version: str, as_of: date, run_id: str, values: Snapshot
) -> None:
    rows = [
        (dataset_version, as_of, metric, label, value, run_id)
        for metric, labels in values.items()
        for label, value in labels.items()
    ]
    with get_connection(settings) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM dq.snapshot_metrics WHERE dataset_version = %s AND as_of_date = %s",
                (dataset_version, as_of),
            )
            cur.executemany(
                "INSERT INTO dq.snapshot_metrics "
                "(dataset_version, as_of_date, metric, label, value, run_id) "
                "VALUES (%s, %s, %s, %s, %s, %s)",
                rows,
            )
        conn.commit()


def compare_snapshot(
    spark: SparkSession,
    tables: Mapping[str, DataFrame],
    dataset_version: str,
    as_of_date: str,
    run_id: str,
    tracer: StepTracer,
    settings: Settings,
) -> Sequence[dict[str, object]]:
    """So snapshot với các tháng trước rồi lưu số liệu. Lỗi ở bước này không làm hỏng lần chạy."""
    as_of = date.fromisoformat(as_of_date)
    try:
        with tracer.step("compare", "month_change") as step:
            values = compute_metrics(spark, tables, as_of)
            step.rows_out = len(values)
            history = _load_history(settings, dataset_version, as_of)
            checks = check_month_change(values, as_of, history)
            _save_metrics(settings, dataset_version, as_of, run_id, values)
    except Exception as exc:
        logger.warning("[Gold] run_id=%s month comparison failed: %s", run_id, exc)
        text = tracer.clean(f"{type(exc).__name__}: {exc}")
        return [make_dq_check("month_change_not_run", "gold.*", "P1", False, 1, text)]
    for chk in checks:
        if not chk["passed"]:
            logger.warning(
                "[Gold] run_id=%s UNUSUAL MONTH as_of=%s %s: %s",
                run_id,
                as_of_date,
                chk["rule_name"],
                chk["details"],
            )
    return checks

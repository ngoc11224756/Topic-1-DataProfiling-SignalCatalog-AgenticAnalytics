"""Khai báo các quy tắc kiểm tra: 15 signal Gold và lỗi nặng M1 ở Silver.

Căn cứ của từng ngưỡng: `docs/m3/dq_signal_suite.md`.
"""

from __future__ import annotations

from dataclasses import dataclass

from src.pipeline.gold_signals import (
    SEASON_EVENTS,
    SILVER_INPUTS,
    VALID_BASKET_TYPES,
    VALID_CATEGORY_GROWTHS,
    VALID_CUSTOMER_STATUSES,
    VALID_INSTALLMENT_PREFERENCES,
    VALID_PRODUCT_GROWTHS,
    VALID_REGION_LATE_RISKS,
    VALID_SECTORS,
)
from src.pipeline.silver.config import (
    BRAZIL_LAT_MAX,
    BRAZIL_LAT_MIN,
    BRAZIL_LNG_MAX,
    BRAZIL_LNG_MIN,
)

PSI_LIMIT = 0.10  # qua từng tháng, signal ổn định chỉ đổi tối đa khoảng 0,03
MINOR_SHARE = 0.001  # lỗi P1 ở Silver được phép tăng tối đa 0,1% số dòng
SEASON_WINDOW_DAYS = 42  # nhãn mùa vụ còn đổi trong 42 ngày sau lễ


@dataclass(frozen=True)
class SignalRule:
    """`invalid` là điều kiện SQL của dòng sai; `g` là bảng Gold, `source` nối thêm Silver."""

    name: str
    table: str
    invalid: str
    source: str = ""
    max_drop: float | None = (
        None  # None: bắt buộc có giá trị; số: mức giảm tối đa của tỷ lệ có giá trị
    )
    psi_limit: float = PSI_LIMIT


@dataclass(frozen=True)
class SilverRule:
    """`failed` là điều kiện SQL của dòng lỗi, `flag` là điều kiện dòng lỗi đã được xử lý."""

    name: str
    table: str
    failed: str
    severity: str = "P1"
    source: str = ""
    flag: str = "FALSE"
    issue: str = ""  # mã vấn đề M1


def _outside(column: str, values: tuple[str, ...]) -> str:
    return f"{column} NOT IN ({', '.join(repr(v) for v in values)})"


_EVENTS = tuple(sorted({name for name, _ in SEASON_EVENTS} | {"black_friday"}))
_EVENT_ARRAY = f"array({', '.join(repr(e) for e in _EVENTS)})"
_ORDERS = "JOIN dq_orders o USING (order_id)"


def _one_label_per_category(column: str) -> str:
    """Signal cấp ngành phải giống nhau ở mọi sản phẩm cùng ngành."""
    return (
        f"JOIN (SELECT category, COUNT(DISTINCT COALESCE({column}, '-')) AS labels "
        "FROM dq_gold GROUP BY category) c USING (category)"
    )


SIGNAL_RULES: tuple[SignalRule, ...] = (
    SignalRule("monetary_total", "customer_signals", "monetary_total < 0"),
    SignalRule(
        "customer_sector",
        "customer_signals",
        _outside("customer_sector", VALID_SECTORS),
        max_drop=0.02,
    ),
    SignalRule(
        "installment_preference",
        "customer_signals",
        _outside("installment_preference", VALID_INSTALLMENT_PREFERENCES)
        + " OR last_monthly_payment < 0 OR last_installments < 1",
    ),
    SignalRule(
        "customer_status",
        "customer_signals",
        _outside("customer_status", VALID_CUSTOMER_STATUSES)
        + " OR (days_since_delivery IS NULL AND customer_status <> 'wait')"
        " OR (customer_status = 'needs_care' AND days_since_delivery > 60)"
        " OR (customer_status = 'ready_to_reoffer' AND days_since_delivery NOT BETWEEN 14 AND 60)"
        " OR (customer_status = 'dormant' AND days_since_delivery <= 60)",
    ),
    SignalRule(
        "basket_type",
        "order_signals",
        _outside("basket_type", VALID_BASKET_TYPES)
        + " OR (basket_type = 'multi_seller') <> (o.distinct_seller_count >= 2)"
        " OR (basket_type = '1_item') <> (o.item_count = 1)",
        source=_ORDERS,
    ),
    SignalRule(
        "region_late_risk",
        "order_signals",
        _outside("region_late_risk", VALID_REGION_LATE_RISKS)
        + " OR region_late_rate_prior NOT BETWEEN 0 AND 1"
        " OR (region_late_risk IS NULL) <> (region_late_rate_prior IS NULL)",
        max_drop=0.02,
    ),
    SignalRule(
        # Bàn giao phải nằm giữa lúc đặt hàng và mốc tính.
        "days_to_promise_at_handover",
        "order_signals",
        "days_to_promise_at_handover > datediff(o.order_estimated_ts, o.order_purchase_ts)"
        " OR days_to_promise_at_handover < datediff(o.order_estimated_ts, g.as_of_date)",
        source=_ORDERS,
        max_drop=0.02,
    ),
    SignalRule(
        "product_recent_orders",
        "product_signals",
        "product_recent_orders < 0 OR product_recent_orders > r.n",
        source="CROSS JOIN (SELECT COUNT(*) AS n FROM dq_orders WHERE order_purchase_ts >= "
        "(SELECT MAX(as_of_date) FROM dq_gold) - INTERVAL 27 DAYS) r",
    ),
    SignalRule(
        "product_growth",
        "product_signals",
        _outside("product_growth", VALID_PRODUCT_GROWTHS)
        + " OR (product_growth IS NOT NULL AND product_recent_orders < 1)",
        max_drop=0.5,
    ),
    SignalRule(
        "category_growth",
        "product_signals",
        _outside("category_growth", VALID_CATEGORY_GROWTHS) + " OR c.labels > 1",
        source=_one_label_per_category("category_growth"),
        max_drop=0.1,
        psi_limit=0.25,
    ),
    SignalRule(
        "category_season",
        "product_signals",
        f"size(array_except(split(category_season, ','), {_EVENT_ARRAY})) > 0 OR c.labels > 1",
        source=_one_label_per_category("category_season"),
        max_drop=0.15,
    ),
    SignalRule(
        "product_early_bad_reviews",
        "product_signals",
        "product_early_bad_reviews NOT BETWEEN 0 AND 10",
        max_drop=0.1,
    ),
    SignalRule(
        "seller_order_drop",
        "seller_signals",
        "seller_order_drop > 1 OR (seller_order_drop = 1) <> (orders_30d = 0)",
        max_drop=0.3,
    ),
    SignalRule(
        "seller_first_30d_orders",
        "seller_signals",
        "seller_first_30d_orders < 1 OR seller_first_30d_orders > s.n",
        source="LEFT JOIN (SELECT seller_id, COUNT(DISTINCT order_id) AS n FROM dq_order_items "
        "GROUP BY seller_id) s USING (seller_id)",
    ),
    SignalRule(
        "seller_prior_bad_rate",
        "seller_signals",
        "seller_prior_bad_rate NOT BETWEEN 0 AND 1",
        max_drop=0.1,
    ),
)

SILVER_KEYS: dict[str, tuple[str, ...]] = {
    "customers": ("customer_id",),
    "sellers": ("seller_id",),
    "products": ("product_id",),
    "dim_geolocation": ("zip_code_prefix",),
    "orders": ("order_id",),
    "order_items": ("order_id", "order_item_id"),
    "order_payments": ("order_id", "payment_sequential"),
    "order_reviews": ("review_id", "order_id"),
}
SILVER_KEY_ISSUES = {"dim_geolocation": "EDA-KEY-01-001", "order_reviews": "EDA-OLI-03-008"}

_ITEM_TOTAL = (
    "LEFT JOIN (SELECT order_id, SUM(price) AS price, COUNT(*) AS n FROM dq_order_items "
    "GROUP BY order_id) i USING (order_id)"
)
_ORPHAN = "has_orphan_order OR has_orphan_product OR has_orphan_seller"
_IN_BRAZIL = (
    f"lat BETWEEN {BRAZIL_LAT_MIN} AND {BRAZIL_LAT_MAX} "
    f"AND lng BETWEEN {BRAZIL_LNG_MIN} AND {BRAZIL_LNG_MAX}"
)

SILVER_RULES: tuple[SilverRule, ...] = (
    SilverRule(
        # Nối sai mức chi tiết làm tiền hàng của đơn bị nhân lên.
        "order_total_matches_items",
        "orders",
        "COALESCE(items_price_total, 0) <> COALESCE(i.price, 0) "
        "OR COALESCE(item_count, 0) <> COALESCE(i.n, 0)",
        severity="P0",
        source=_ITEM_TOTAL,
        issue="EDA-OLI-01-003",
    ),
    *(
        SilverRule("cast_error", table, "has_cast_error", flag="has_cast_error")
        for table in SILVER_INPUTS
    ),
    SilverRule(
        "required_columns",
        "orders",
        "customer_unique_id IS NULL OR customer_state IS NULL OR order_status IS NULL "
        "OR order_purchase_ts IS NULL OR order_estimated_ts IS NULL",
    ),
    SilverRule(
        "required_columns",
        "order_items",
        "product_id IS NULL OR seller_id IS NULL OR price IS NULL",
    ),
    SilverRule("unknown_status", "orders", "has_unknown_status", flag="has_unknown_status"),
    SilverRule("orphan_keys", "order_items", _ORPHAN, flag=_ORPHAN),
    SilverRule(
        "price_not_positive",
        "order_items",
        "price <= 0 OR freight_value < 0",
        flag="has_negative_amount OR has_zero_price",
    ),
    SilverRule(
        "score_out_of_range",
        "order_reviews",
        "has_invalid_score OR review_score NOT BETWEEN 1 AND 5",
        flag="has_invalid_score",
    ),
    SilverRule(
        "time_order",
        "orders",
        "has_timestamp_anomaly OR order_carrier_ts < order_purchase_ts "
        "OR order_delivered_ts < order_purchase_ts OR order_delivered_ts < order_carrier_ts",
        flag="has_timestamp_anomaly",
        issue="EDA-TIM-02-019",
    ),
    SilverRule(
        "delivered_missing_date",
        "orders",
        "order_status = 'delivered' AND (order_approved_ts IS NULL "
        "OR order_carrier_ts IS NULL OR order_delivered_ts IS NULL)",
        flag="has_status_date_conflict",
        issue="EDA-OLI-02-025",
    ),
    SilverRule(
        "review_before_purchase",
        "order_reviews",
        "has_review_before_purchase OR review_creation_dt < DATE(o.order_purchase_ts)",
        source="JOIN dq_orders o USING (order_id)",
        flag="has_review_before_purchase",
        issue="EDA-OLI-03-020",
    ),
    SilverRule(
        "shipping_limit_out_of_window",
        "order_items",
        "has_invalid_shipping_limit",
        flag="has_invalid_shipping_limit AND shipping_limit_date IS NULL",
        issue="EDA-TIM-03-032",
    ),
    *(
        SilverRule(
            "city_not_normalized",
            f"{who}s",
            f"{who}_city_norm RLIKE '[^a-z0-9]'",
            issue="EDA-DIS-03-005",
        )
        for who in ("customer", "seller")
    ),
    SilverRule(
        "category_not_translated",
        "products",
        "has_untranslated_category "
        "OR (product_category_name_pt IS NOT NULL AND product_category_name_en IS NULL)",
        flag="has_untranslated_category",
        issue="EDA-REL-01-026",
    ),
    SilverRule(
        "weight_not_positive",
        "products",
        "has_invalid_weight OR product_weight_g <= 0",
        flag="has_invalid_weight",
        issue="EDA-OLI-05-033",
    ),
    SilverRule(
        "coordinates_outside_brazil",
        "dim_geolocation",
        f"outside_brazil_coord_count > 0 OR NOT ({_IN_BRAZIL})",
        flag=f"lat IS NULL OR ({_IN_BRAZIL})",
        issue="EDA-OLI-05-022",
    ),
)

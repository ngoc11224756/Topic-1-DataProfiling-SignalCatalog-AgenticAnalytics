"""Tầng Gold: tính 15 signal của M2 từ Silver, kiểm tra DQ, ghi Parquet lên MinIO và nạp PostgreSQL.

Định nghĩa từng signal xem `docs/m2/signal_catalog.md` và data dictionary
`docs/m2/gold_data_dictionary.md`. Mỗi profiling là một bảng:
`customer_signals` (4), `order_signals` (3), `product_signals` (5), `seller_signals` (3).

Usage:
    python -m src.pipeline.gold_signals --dataset-version kaggle_v1
"""

from __future__ import annotations

import argparse
import re
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import TYPE_CHECKING

from psycopg import sql

from src.common.config import SERVING_DATASET_VERSION as SERVING_DATASET_VERSION
from src.common.config import Settings, ensure_serving_version, get_settings
from src.common.db import (
    apply_migrations,
    finalize_dq_run,
    get_connection,
    make_dq_check,
    record_dq_failure,
    start_pipeline_run,
)
from src.common.logging_utils import (
    configure_logging,
    format_summary_table,
    generate_run_id,
    get_logger,
    install_sigterm_handler,
)
from src.common.spark_pg import get_spark, write_pg
from src.common.step_trace import StepTracer
from src.dq.month_change import compare_snapshot, month_ends
from src.pipeline.gold_stages import (
    COMPONENTS,
    ENTITY_COUNT_SQL,
    SIGNAL_TOTALS,
    as_number,
    check_component,
    check_input,
    check_input_money,
    check_merge,
    compare_totals,
    component_view,
    merge_sql,
    split_signal_sql,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = get_logger(__name__)

WINDOW_START = "2017-01-01"
MIN_LATE_HISTORY = 500  # số đơn đã giao tối thiểu để tính tỷ lệ trễ chung của sàn
SILVER_INPUTS = ("orders", "order_items", "order_payments", "order_reviews", "products")
_STAGING_ADVISORY_LOCK_KEY = "olist_gold_signals_swap"

# Khoá chính thực thể của từng bảng Gold (PK bảng là (as_of_date, entity_key)).
LATEST_ONLY_TABLES = frozenset({"order_signals"})
GOLD_PRIMARY_KEYS: dict[str, str] = {
    "customer_signals": "customer_unique_id",
    "order_signals": "order_id",
    "product_signals": "product_id",
    "seller_signals": "seller_id",
}

# Thứ tự cột chuẩn khớp `migrations/004_gold_signals.sql`.
GOLD_TABLE_COLUMNS: dict[str, tuple[str, ...]] = {
    "customer_signals": (
        "as_of_date",
        "customer_unique_id",
        "monetary_total",
        "customer_sector",
        "installment_preference",
        "customer_status",
        "last_monthly_payment",
        "days_since_delivery",
        "last_installments",
        "purchased_product_ids",
    ),
    "order_signals": (
        "as_of_date",
        "order_id",
        "basket_type",
        "region_late_risk",
        "days_to_promise_at_handover",
        "region_late_rate_prior",
        "customer_unique_id",
        "customer_state",
        "order_purchase_ts",
        "delivery_state",
        "days_since_delivery",
        "order_estimated_ts",
    ),
    "product_signals": (
        "as_of_date",
        "product_id",
        "product_recent_orders",
        "product_growth",
        "category_growth",
        "category_season",
        "product_early_bad_reviews",
        "category",
        "sector",
        "median_price",
        "main_seller_id",
    ),
    "seller_signals": (
        "as_of_date",
        "seller_id",
        "seller_order_drop",
        "seller_first_30d_orders",
        "seller_prior_bad_rate",
        "seller_age_days",
        "is_first_order_left_censored",
        "orders_30d",
    ),
}

# 12 nhóm ngành của notebook 03, khớp theo phần đầu của tên danh mục tiếng Anh.
SECTOR_PREFIXES: dict[str, str] = {
    "home_appliances": "home_appliances|small_appliances|air_conditioning|portable_kitchen",
    "home_furniture": (
        "bed_bath_table|furniture|housewares|home_comfort|kitchen_dining|office_furniture"
        "|christmas_supplies|party_supplies|flowers|la_cuisine"
    ),
    "electronics_tech": (
        "computers|electronics|telephony|fixed_telephony|tablets|audio|consoles_games"
        "|pc_gamer|cine_photo"
    ),
    "health_beauty": "health_beauty|perfumery|diapers",
    "fashion_accessories": "watches_gifts|fashion|luggage",
    "sports_leisure": "sports_leisure|musical_instruments",
    "toys_baby_gifts": "toys|baby|cool_stuff",
    "garden_construction_tools": (
        "garden_tools|construction_tools|home_construction|signaling_and_security"
        "|agro_industry|industry_commerce|security_and_services"
    ),
    "auto": "auto",
    "books_stationery_media": "stationery|books|art|dvds|music|cds_",
    "pet_shop": "pet_shop",
    "food_drinks": "food|drinks",
}
SECTOR_SQL = (
    "CASE WHEN cat IS NULL THEN 'unknown' "
    + " ".join(f"WHEN cat RLIKE '^({rx})' THEN '{name}'" for name, rx in SECTOR_PREFIXES.items())
    + " ELSE 'other' END"
)

VALID_SECTORS: tuple[str, ...] = (*SECTOR_PREFIXES.keys(), "other", "unknown")
VALID_INSTALLMENT_PREFERENCES: tuple[str, ...] = (
    "cc_6plus",
    "cc_2_5x",
    "cc_1x",
    "boleto",
    "other",
)
VALID_CUSTOMER_STATUSES: tuple[str, ...] = (
    "needs_care",
    "wait",
    "ready_to_reoffer",
    "dormant",
)
VALID_BASKET_TYPES: tuple[str, ...] = ("1_item", "multi_item_same_seller", "multi_seller")
VALID_REGION_LATE_RISKS: tuple[str, ...] = ("high_risk", "low_risk")
VALID_DELIVERY_STATES: tuple[str, ...] = ("delivered", "in_transit", "awaiting_handover")
VALID_PRODUCT_GROWTHS: tuple[str, ...] = ("surging", "steady", "cooling")
VALID_CATEGORY_GROWTHS: tuple[str, ...] = ("growing", "stable", "declining")

# Các ràng buộc enum khớp CHECK trong `004_gold_signals.sql`: (cột, miền giá trị, cho phép NULL).
_ENUM_SPECS: dict[str, tuple[tuple[str, tuple[str, ...], bool], ...]] = {
    "customer_signals": (
        ("customer_sector", VALID_SECTORS, False),
        ("installment_preference", VALID_INSTALLMENT_PREFERENCES, False),
        ("customer_status", VALID_CUSTOMER_STATUSES, False),
    ),
    "order_signals": (
        ("basket_type", VALID_BASKET_TYPES, False),
        ("region_late_risk", VALID_REGION_LATE_RISKS, True),
        ("delivery_state", VALID_DELIVERY_STATES, False),
    ),
    "product_signals": (
        ("product_growth", VALID_PRODUCT_GROWTHS, True),
        ("category_growth", VALID_CATEGORY_GROWTHS, True),
        ("sector", VALID_SECTORS, False),
    ),
    "seller_signals": (),
}

# Các điều kiện vi phạm NOT NULL / CHECK số khớp `004_gold_signals.sql`.
_RANGE_VIOLATION_SPECS: dict[str, tuple[str, ...]] = {
    "customer_signals": (
        "monetary_total IS NULL OR monetary_total < 0",
        "last_monthly_payment IS NOT NULL AND last_monthly_payment < 0",
        "days_since_delivery IS NOT NULL AND days_since_delivery < 0",
        "last_installments IS NOT NULL AND last_installments < 1",
        "purchased_product_ids IS NULL",
    ),
    "order_signals": (
        "region_late_rate_prior IS NOT NULL AND "
        "(region_late_rate_prior < 0 OR region_late_rate_prior > 1)",
        "customer_unique_id IS NULL",
        "order_purchase_ts IS NULL",
        "order_estimated_ts IS NULL",
        "days_since_delivery IS NOT NULL AND days_since_delivery < 0",
    ),
    "product_signals": (
        "product_recent_orders IS NULL OR product_recent_orders < 0",
        "product_early_bad_reviews IS NOT NULL AND "
        "(product_early_bad_reviews < 0 OR product_early_bad_reviews > 10)",
        "category IS NULL",
        "median_price IS NULL OR median_price < 0",
        "main_seller_id IS NULL",
    ),
    "seller_signals": (
        "seller_order_drop IS NOT NULL AND seller_order_drop > 1",
        "seller_first_30d_orders IS NULL OR seller_first_30d_orders < 1",
        "seller_prior_bad_rate IS NOT NULL AND "
        "(seller_prior_bad_rate < 0 OR seller_prior_bad_rate > 1)",
        "seller_age_days IS NULL OR seller_age_days < 0",
        "is_first_order_left_censored IS NULL",
        "orders_30d IS NULL OR orders_30d < 0",
    ),
}

# Các bước dùng chung. `t0` là đầu ngày sau ngày mốc: mọi sự kiện phải xảy ra trước `t0`.
BASE_VIEWS: tuple[tuple[str, str], ...] = (
    (
        # Ngày giao và cờ trễ chỉ có khi đơn đã giao tính đến ngày mốc; cờ trễ bỏ đơn sai thứ tự
        # thời gian (không dùng `is_delivered_late` vì Silver ghi FALSE cho đơn chưa giao).
        "g_orders",
        """
        SELECT o.order_id, o.customer_unique_id, o.customer_state, o.order_purchase_ts,
               o.order_estimated_ts, o.item_count, o.distinct_seller_count, o.items_price_total,
               o.max_installments, o.primary_payment_type, o.has_timestamp_anomaly,
               CASE WHEN o.order_carrier_ts < {t0} THEN o.order_carrier_ts END AS carrier_ts,
               CASE WHEN o.order_delivered_ts < {t0} THEN o.order_delivered_ts END AS delivered_ts,
               CASE WHEN o.order_delivered_ts < {t0}
                    THEN CAST(
                        FLOOR((unix_timestamp({t0}) - 1 - unix_timestamp(o.order_delivered_ts))
                              / 86400)
                        AS INT
                    )
               END AS days_since_delivery,
               CASE WHEN o.order_delivered_ts < {t0} AND NOT o.has_timestamp_anomaly
                    THEN o.delivery_delay_days > 0 END AS is_late
        FROM orders o
        WHERE o.order_purchase_ts >= TIMESTAMP '{window_start}' AND o.order_purchase_ts < {t0}
          AND o.order_status NOT IN ('canceled', 'unavailable')
          AND EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = o.order_id)
        """,
    ),
    (
        "g_items",
        """
        SELECT i.order_id, i.order_item_id, i.product_id, i.seller_id, i.price,
               p.product_category_name_en AS cat, o.order_purchase_ts
        FROM order_items i
        JOIN g_orders o USING (order_id)
        LEFT JOIN products p USING (product_id)
        """,
    ),
    (
        # Mỗi đơn lấy đánh giá trả lời muộn nhất tính đến ngày mốc.
        "g_reviews",
        """
        SELECT order_id,
               max_by(CAST(review_score <= 2 AS INT), struct(review_answer_ts, review_id)) AS is_bad,
               MAX(review_answer_ts) AS answer_ts
        FROM order_reviews
        WHERE review_answer_ts < {t0} AND NOT has_review_before_purchase AND review_score BETWEEN 1 AND 5
        GROUP BY order_id
        """,
    ),
)

CUSTOMER_SQL = """
    WITH main_item AS (  -- ngành của đơn là ngành của món đắt nhất
        SELECT order_id, {sector_sql} AS sector
        FROM (
            SELECT order_id, max_by(cat, struct(price, -order_item_id)) AS cat
            FROM g_items GROUP BY order_id
        )
    ),
    o AS (
        SELECT g.*, m.sector, r.is_bad,
               CASE
                   WHEN g.primary_payment_type = 'credit_card' AND g.max_installments >= 6 THEN 'cc_6plus'
                   WHEN g.primary_payment_type = 'credit_card' AND g.max_installments >= 2 THEN 'cc_2_5x'
                   WHEN g.primary_payment_type = 'credit_card' THEN 'cc_1x'
                   WHEN g.primary_payment_type = 'boleto' THEN 'boleto'
                   ELSE 'other'
               END AS pay_style,
               LAG(g.order_purchase_ts) OVER (
                   PARTITION BY g.customer_unique_id ORDER BY g.order_purchase_ts, g.order_id) AS prev_ts
        FROM g_orders g
        JOIN main_item m USING (order_id)
        LEFT JOIN g_reviews r USING (order_id)
    ),
    grp AS (  -- các đơn cách nhau tối đa 24 giờ là một lần mua thực
        SELECT customer_unique_id, sector, order_purchase_ts,
               SUM(CASE WHEN order_purchase_ts <= prev_ts + INTERVAL 24 HOURS THEN 0 ELSE 1 END) OVER (
                   PARTITION BY customer_unique_id ORDER BY order_purchase_ts, order_id) AS purchase_group
        FROM o
    ),
    money AS (
        SELECT customer_unique_id,
               CAST(COALESCE(SUM(CASE WHEN delivered_ts IS NOT NULL THEN items_price_total END), 0)
                    AS DECIMAL(12, 2)) AS monetary_total
        FROM o GROUP BY customer_unique_id
    ),
    sector AS (  -- ngành có nhiều lần mua nhất, hoà thì lấy lần gần nhất; 'unknown' xếp cuối
        SELECT customer_unique_id,
               max_by(sector, struct(sector <> 'unknown', n, last_ts, sector)) AS customer_sector
        FROM (
            SELECT customer_unique_id, sector, COUNT(DISTINCT purchase_group) AS n,
                   MAX(order_purchase_ts) AS last_ts
            FROM grp GROUP BY customer_unique_id, sector
        )
        GROUP BY customer_unique_id
    ),
    pay AS (
        SELECT customer_unique_id,
               max_by(pay_style, struct(n, last_ts, pay_style)) AS installment_preference
        FROM (
            SELECT customer_unique_id, pay_style, COUNT(*) AS n, MAX(order_purchase_ts) AS last_ts
            FROM o GROUP BY customer_unique_id, pay_style
        )
        GROUP BY customer_unique_id
    ),
    last_order AS (
        SELECT customer_unique_id, order_id, delivered_ts, days_since_delivery,
               primary_payment_type, max_installments,
               COALESCE(is_bad = 1, FALSE) OR COALESCE(is_late, FALSE) AS has_problem
        FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY customer_unique_id ORDER BY order_purchase_ts DESC, order_id DESC) AS rn
            FROM o
        )
        WHERE rn = 1
    ),
    card AS (  -- chỉ phần trả bằng thẻ, không lẫn voucher hoặc boleto
        SELECT order_id, SUM(payment_value) / GREATEST(MAX(payment_installments), 1) AS monthly
        FROM order_payments WHERE payment_type = 'credit_card' GROUP BY order_id
    ),
    bought AS (  -- để không gợi ý lại món khách đã mua
        SELECT g.customer_unique_id, sort_array(collect_set(i.product_id)) AS purchased_product_ids
        FROM g_orders g JOIN g_items i USING (order_id)
        GROUP BY g.customer_unique_id
    )
    -- [GỘP BẢNG]
    SELECT customer_unique_id, m.monetary_total, s.customer_sector, p.installment_preference,
           CASE
               WHEN lo.delivered_ts IS NULL THEN 'wait'
               WHEN lo.has_problem AND lo.days_since_delivery <= 60 THEN 'needs_care'
               WHEN lo.days_since_delivery < 14 THEN 'wait'
               WHEN lo.days_since_delivery <= 60 THEN 'ready_to_reoffer'
               ELSE 'dormant'
           END AS customer_status,
           CAST(c.monthly AS DECIMAL(12, 2)) AS last_monthly_payment,
           lo.days_since_delivery,
           CASE WHEN lo.primary_payment_type = 'credit_card' AND lo.max_installments >= 1
                THEN CAST(lo.max_installments AS INT) END AS last_installments,
           b.purchased_product_ids
    FROM money m
    JOIN sector s USING (customer_unique_id)
    JOIN pay p USING (customer_unique_id)
    JOIN last_order lo USING (customer_unique_id)
    JOIN bought b USING (customer_unique_id)
    LEFT JOIN card c ON c.order_id = lo.order_id
"""

ORDER_SQL = """
    WITH months AS (
        SELECT DISTINCT date_trunc('MONTH', order_purchase_ts) AS m FROM g_orders
    ),
    monthly_deliv AS (  -- gom theo (tháng giao, bang) trước khi join để tránh O(M*N)
        SELECT date_trunc('MONTH', delivered_ts) AS dm,
               customer_state,
               SUM(CAST(is_late AS INT)) AS n_late,
               COUNT(*) AS n
        FROM g_orders
        WHERE is_late IS NOT NULL
        GROUP BY date_trunc('MONTH', delivered_ts), customer_state
    ),
    state_hist AS (  -- mọi đơn đã giao trước tháng đặt hàng
        SELECT months.m, d.customer_state, SUM(d.n_late) AS n_late, SUM(d.n) AS n
        FROM months JOIN monthly_deliv d ON d.dm < months.m
        GROUP BY months.m, d.customer_state
    ),
    overall AS (
        SELECT m, SUM(n_late) / SUM(n) AS rate FROM state_hist
        GROUP BY m HAVING SUM(n) >= {min_history}
    ),
    risk AS (  -- làm mượt: bang ít đơn được kéo về tỷ lệ chung của sàn (m = 20)
        SELECT s.m, s.customer_state, (s.n_late + 20 * a.rate) / (s.n + 20) AS rate
        FROM state_hist s JOIN overall a USING (m)
    )
    -- [GỘP BẢNG]
    SELECT o.order_id,
           CASE WHEN o.distinct_seller_count >= 2 THEN 'multi_seller'
                WHEN o.item_count >= 2 THEN 'multi_item_same_seller'
                ELSE '1_item' END AS basket_type,
           CASE WHEN r.rate > a.rate THEN 'high_risk'
                WHEN a.rate IS NOT NULL THEN 'low_risk' END AS region_late_risk,
           CASE WHEN NOT o.has_timestamp_anomaly
                THEN datediff(CAST(o.order_estimated_ts AS DATE), CAST(o.carrier_ts AS DATE))
           END AS days_to_promise_at_handover,
           CAST(COALESCE(r.rate, a.rate) AS DECIMAL(5, 4)) AS region_late_rate_prior,
           o.customer_unique_id,
           o.customer_state,
           o.order_purchase_ts,
           CASE WHEN o.delivered_ts IS NOT NULL THEN 'delivered'
                WHEN o.carrier_ts IS NOT NULL THEN 'in_transit'
                ELSE 'awaiting_handover' END AS delivery_state,
           o.days_since_delivery,
           o.order_estimated_ts
    FROM g_orders o
    LEFT JOIN overall a ON a.m = date_trunc('MONTH', o.order_purchase_ts)
    LEFT JOIN risk r ON r.m = a.m AND r.customer_state = o.customer_state
"""

# Các dịp lễ có trong dữ liệu. Dịp có 2 năm thì ngành phải đạt mốc ở cả 2 năm mới được gắn nhãn.
SEASON_EVENTS = (
    ("valentines_br", "2017-06-12"),
    ("valentines_br", "2018-06-12"),
    ("mothers_day", "2017-05-14"),
    ("mothers_day", "2018-05-13"),
    ("fathers_day", "2017-08-13"),
    ("fathers_day", "2018-08-12"),
    ("childrens_day", "2017-10-12"),
    ("christmas", "2017-12-25"),
)

PRODUCT_SQL = """
    WITH po AS (SELECT DISTINCT order_id, product_id, order_purchase_ts AS ts FROM g_items),
    co AS (SELECT DISTINCT order_id, cat, order_purchase_ts AS ts FROM g_items),
    prod AS (
        SELECT product_id, cat, {sector_sql} AS sector, median_price
        FROM (
            SELECT product_id,
                   MAX(cat) AS cat,
                   COALESCE(
                       CAST(ROUND(percentile(CAST(price AS DOUBLE), 0.5), 2) AS DECIMAL(12, 2)),
                       CAST(0 AS DECIMAL(12, 2))
                   ) AS median_price
            FROM g_items GROUP BY product_id
        )
    ),
    main_seller AS (
        SELECT product_id,
               max_by(seller_id, struct(n_orders, last_ts, seller_id)) AS main_seller_id
        FROM (
            SELECT product_id, seller_id,
                   COUNT(DISTINCT order_id) AS n_orders,
                   MAX(order_purchase_ts) AS last_ts
            FROM g_items
            WHERE seller_id IS NOT NULL
            GROUP BY product_id, seller_id
        )
        GROUP BY product_id
    ),
    cnt AS (
        SELECT product_id,
               CAST(COUNT(CASE WHEN ts >= {t0} - INTERVAL 28 DAYS THEN 1 END) AS INT) AS n28,
               COUNT(CASE WHEN ts < {t0} - INTERVAL 28 DAYS
                           AND ts >= {t0} - INTERVAL 84 DAYS THEN 1 END) / 2 AS base28
        FROM po GROUP BY product_id
    ),
    top5 AS (  -- top 5% số đơn trong các món có bán
        SELECT product_id, growth, percentile(growth, array(0.25, 0.75)) OVER () AS q
        FROM (
            SELECT product_id, n28 / (base28 + 0.5) AS growth,
                   n28 >= percentile(n28, 0.95) OVER () AS is_top5
            FROM cnt WHERE n28 > 0
        )
        WHERE is_top5
    ),
    cat_cnt AS (
        SELECT cat,
               COUNT(CASE WHEN ts >= {t0} - INTERVAL 28 DAYS THEN 1 END) AS n_now,
               COUNT(CASE WHEN ts < {t0} - INTERVAL 28 DAYS THEN 1 END) / 2 AS n_base
        FROM co WHERE cat IS NOT NULL AND ts >= {t0} - INTERVAL 84 DAYS GROUP BY cat
    ),
    cat_growth AS (  -- thị phần 4 tuần gần nhất so với 8 tuần trước, ngành có nền từ 20 đơn
        SELECT cat, ratio, percentile(ratio, array(0.25, 0.75)) OVER () AS q
        FROM (
            SELECT cat, n_base, (n_now / NULLIF(SUM(n_now) OVER (), 0))
                   / NULLIF(n_base / NULLIF(SUM(n_base) OVER (), 0), 0) AS ratio
            FROM cat_cnt
        )
        WHERE n_base >= 20 AND ratio IS NOT NULL
    ),
    event_cnt AS (  -- 3 tuần trước lễ (dừng trước lễ 5 ngày) so với 6 tuần trước và sau đợt đó
        SELECT e.event, e.day, co.cat,
               COUNT(CASE WHEN ts >= e.day - INTERVAL 25 DAYS
                           AND ts < e.day - INTERVAL 4 DAYS THEN 1 END) AS x1,
               COUNT(CASE WHEN ts < e.day - INTERVAL 25 DAYS
                            OR ts >= e.day + INTERVAL 5 DAYS THEN 1 END) AS x0
        FROM ({events}) e
        JOIN co ON co.ts >= e.day - INTERVAL 67 DAYS AND co.ts < e.day + INTERVAL 48 DAYS
        WHERE co.cat IS NOT NULL AND e.day < {t0}
        GROUP BY e.event, e.day, co.cat
    ),
    event_test AS (
        SELECT *, SUM(x1) OVER (PARTITION BY event, day) AS n1,
               SUM(x0) OVER (PARTITION BY event, day) AS n0
        FROM event_cnt
    ),
    event_pass AS (
        SELECT event, cat, COUNT(*) AS n_pass
        FROM event_test
        WHERE x1 >= 30 AND x0 > 0 AND x1 / n1 >= 1.15 * x0 / n0
          AND x1 / n1 - x0 / n0 >= 1.6 * sqrt(
              (x1 + x0) / (n1 + n0) * (1 - (x1 + x0) / (n1 + n0)) * (1 / n1 + 1 / n0))
        GROUP BY event, cat
    ),
    black_friday AS (  -- 5 ngành tăng nhịp đơn mỗi ngày mạnh nhất trong 24-26/11/2017
        SELECT 'black_friday' AS event, cat
        FROM (
            SELECT cat,
                   COUNT(CASE WHEN ts >= TIMESTAMP '2017-11-24' THEN 1 END) AS x1,
                   COUNT(CASE WHEN ts < TIMESTAMP '2017-11-20' THEN 1 END) AS x0
            FROM co
            WHERE cat IS NOT NULL AND ts >= TIMESTAMP '2017-11-01'
              AND ts < TIMESTAMP '2017-11-27' AND TIMESTAMP '2017-11-27' <= {t0}
            GROUP BY cat
        )
        WHERE x1 >= 40 AND x0 > 0
        ORDER BY x1 / x0 DESC, cat LIMIT 5
    ),
    season AS (
        SELECT cat, concat_ws(',', sort_array(collect_list(event))) AS events
        FROM (
            SELECT p.event, p.cat FROM event_pass p
            JOIN (SELECT event, COUNT(DISTINCT day) AS n_year FROM event_cnt GROUP BY event) y
              ON y.event = p.event AND y.n_year = p.n_pass
            UNION ALL SELECT event, cat FROM black_friday
        )
        GROUP BY cat
    ),
    early AS (  -- đúng 10 đánh giá đầu của đơn 1 món, giao đúng hẹn
        SELECT product_id, CAST(SUM(is_bad) AS INT) AS n_bad
        FROM (
            SELECT i.product_id, r.is_bad,
                   ROW_NUMBER() OVER (
                       PARTITION BY i.product_id
                       ORDER BY r.answer_ts, o.order_purchase_ts, o.order_id) AS k
            FROM g_orders o
            JOIN g_reviews r USING (order_id)
            JOIN g_items i USING (order_id)
            WHERE o.item_count = 1 AND NOT o.is_late
        )
        WHERE k <= 10 GROUP BY product_id HAVING COUNT(*) = 10
    )
    -- [GỘP BẢNG]
    SELECT product_id, c.n28 AS product_recent_orders,
           CASE WHEN t.growth >= t.q[1] THEN 'surging'
                WHEN t.growth <= t.q[0] THEN 'cooling'
                WHEN t.growth IS NOT NULL THEN 'steady' END AS product_growth,
           CASE WHEN g.ratio >= g.q[1] THEN 'growing'
                WHEN g.ratio <= g.q[0] THEN 'declining'
                WHEN g.ratio IS NOT NULL THEN 'stable' END AS category_growth,
           s.events AS category_season,
           e.n_bad AS product_early_bad_reviews,
           COALESCE(p.cat, 'unknown') AS category,
           p.sector,
           p.median_price,
           ms.main_seller_id
    FROM cnt c
    JOIN prod p USING (product_id)
    LEFT JOIN main_seller ms USING (product_id)
    LEFT JOIN top5 t USING (product_id)
    LEFT JOIN cat_growth g ON g.cat = p.cat
    LEFT JOIN season s ON s.cat = p.cat
    LEFT JOIN early e USING (product_id)
"""

SELLER_SQL = """
    WITH so AS (SELECT DISTINCT order_id, seller_id, order_purchase_ts AS ts FROM g_items),
    f AS (SELECT seller_id, MIN(ts) AS first_ts FROM so GROUP BY seller_id),
    cnt AS (
        SELECT so.seller_id, f.first_ts,
               COUNT(CASE WHEN ts >= {t0} - INTERVAL 30 DAYS THEN 1 END) AS n30,
               COUNT(CASE WHEN ts < {t0} - INTERVAL 30 DAYS
                           AND ts >= {t0} - INTERVAL 90 DAYS THEN 1 END) / 2 AS base30,
               CAST(COUNT(CASE WHEN ts < f.first_ts + INTERVAL 30 DAYS THEN 1 END) AS INT) AS d30
        FROM so JOIN f USING (seller_id) GROUP BY so.seller_id, f.first_ts
    ),
    bad AS (  -- mọi đơn hợp lệ có đánh giá, mỗi cặp người bán và đơn tính một lần
        SELECT so.seller_id, AVG(r.is_bad) AS bad_rate
        FROM so JOIN g_reviews r USING (order_id)
        GROUP BY so.seller_id HAVING COUNT(*) >= 10
    )
    -- [GỘP BẢNG]
    SELECT seller_id,
           CASE WHEN c.base30 >= 5 THEN CAST(1 - c.n30 / c.base30 AS DECIMAL(8, 4)) END
               AS seller_order_drop,
           c.d30 AS seller_first_30d_orders,
           CAST(b.bad_rate AS DECIMAL(5, 4)) AS seller_prior_bad_rate,
           CAST(FLOOR((unix_timestamp({t0}) - 1 - unix_timestamp(c.first_ts)) / 86400) AS INT)
               AS seller_age_days,
           c.first_ts < TIMESTAMP '2017-02-01' AS is_first_order_left_censored,
           CAST(c.n30 AS INT) AS orders_30d
    FROM cnt c LEFT JOIN bad b USING (seller_id)
"""

SIGNAL_SQL = {
    "customer_signals": CUSTOMER_SQL,
    "order_signals": ORDER_SQL,
    "product_signals": PRODUCT_SQL,
    "seller_signals": SELLER_SQL,
}


@dataclass(frozen=True)
class GoldDQResult:
    """Row counts, DQ checks, and reconciled Gold GMV returned by `evaluate_gold_dq`."""

    counts: dict[str, int]
    checks: list[dict[str, object]]
    total_gmv_brl: Decimal


def _enum_violation_expr(column: str, valid_values: tuple[str, ...], nullable: bool) -> str:
    quoted = ", ".join(f"'{val}'" for val in valid_values)
    if nullable:
        return f"({column} IS NOT NULL AND {column} NOT IN ({quoted}))"
    return f"({column} IS NULL OR {column} NOT IN ({quoted}))"


def _raise_if_p0_failed(checks: Sequence[Mapping[str, object]]) -> None:
    failed_p0 = [chk for chk in checks if chk["severity"] == "P0" and not chk["passed"]]
    if failed_p0:
        summary = "; ".join(
            f"{chk['target_table']}.{chk['rule_name']} ({chk['details']})" for chk in failed_p0
        )
        raise ValueError(f"Gold P0 DQ check(s) failed: {summary}")


def _staging_suffix(run_id: str | None) -> str:
    if run_id:
        cleaned = re.sub(r"[^a-zA-Z0-9]", "_", run_id).strip("_")
        trimmed = cleaned[-16:].strip("_").lower()
        if trimmed:
            return trimmed
    return uuid.uuid4().hex[:8]


def _build_gold_signals_with_base(
    spark: SparkSession,
    silver: dict[str, DataFrame],
    as_of_date: str,
    *,
    cache_base: bool = False,
    tracer: StepTracer | None = None,
    checks_out: list[dict[str, object]] | None = None,
    totals_out: dict[str, dict[str, Decimal]] | None = None,
) -> tuple[dict[str, DataFrame], list[DataFrame]]:
    """Tính 4 bảng signal từ các bảng Silver; tuỳ chọn cache các base view dùng chung.

    Có `tracer` thì tính và kiểm tra từng phần trước, rồi mới gộp bảng và kiểm tra lại. Kết quả
    kiểm tra thêm vào `checks_out`, tổng từng signal sau khi gộp ghi vào `totals_out`.
    """
    cutoff = date.fromisoformat(as_of_date)
    events = " UNION ALL ".join(
        f"SELECT '{name}' AS event, TIMESTAMP '{day}' AS day" for name, day in SEASON_EVENTS
    )
    params = {
        "t0": f"(TIMESTAMP '{cutoff}' + INTERVAL 1 DAY)",
        "window_start": WINDOW_START,
        "events": events,
        "min_history": MIN_LATE_HISTORY,
        "sector_sql": SECTOR_SQL,
    }
    for name in SILVER_INPUTS:
        silver[name].createOrReplaceTempView(name)

    base_dfs: list[DataFrame] = []
    try:
        for view, view_sql in BASE_VIEWS:
            if tracer is None:
                base_df = spark.sql(view_sql.format(**params))
                if cache_base:
                    base_df = base_df.cache()
                    base_dfs.append(base_df)
                base_df.createOrReplaceTempView(view)
                continue
            with tracer.step("compute", f"base.{view}") as step:
                base_df = spark.sql(view_sql.format(**params)).cache()
                base_dfs.append(base_df)
                base_df.createOrReplaceTempView(view)
                step.rows_out = base_df.count()

        if tracer is not None:
            tables = _build_tables_by_stage(
                spark,
                cutoff,
                params,
                tracer,
                base_dfs,
                checks_out if checks_out is not None else [],
                totals_out if totals_out is not None else {},
            )
            return tables, base_dfs

        tables = {
            table: spark.sql(
                f"SELECT DATE '{cutoff}' AS as_of_date, s.* FROM ({sig_sql.format(**params)}) s"
            )
            for table, sig_sql in SIGNAL_SQL.items()
        }
    except BaseException:
        for base_df in base_dfs:
            base_df.unpersist()
        raise
    return tables, base_dfs


def _build_tables_by_stage(
    spark: SparkSession,
    cutoff: date,
    params: Mapping[str, object],
    tracer: StepTracer,
    cached: list[DataFrame],
    checks_out: list[dict[str, object]],
    totals_out: dict[str, dict[str, Decimal]],
) -> dict[str, DataFrame]:
    """Khúc 1: tính từng phần. Khúc 2: gộp bảng. Kiểm tra P0 sai thì dừng ngay tại khúc đó."""
    entity_counts: dict[str, int] = {}
    for table, components in COMPONENTS.items():
        ctes, _ = split_signal_sql(SIGNAL_SQL[table].format(**params))
        entity_counts[table] = int(spark.sql(ENTITY_COUNT_SQL[table]).first()[0])
        for component in components:
            with tracer.step("compute", f"{table}.{component.name}") as step:
                df = spark.sql(f"{ctes} SELECT * FROM {component.name}").cache()
                cached.append(df)
                df.createOrReplaceTempView(component_view(table, component.name))
                step.rows_out, checks = check_component(df, table, component, entity_counts[table])
                checks_out.extend(tracer.record_checks(checks, "compute"))
                _raise_if_p0_failed(checks)

    tables: dict[str, DataFrame] = {}
    for table in COMPONENTS:
        _, final_select = split_signal_sql(SIGNAL_SQL[table].format(**params))
        with tracer.step("merge", table) as step:
            df = spark.sql(
                f"SELECT DATE '{cutoff}' AS as_of_date, s.* "
                f"FROM ({merge_sql(table, final_select)}) s"
            ).cache()
            cached.append(df)
            step.rows_out, totals_out[table], checks = check_merge(
                spark, df, table, entity_counts[table]
            )
            checks_out.extend(tracer.record_checks(checks, "merge"))
            _raise_if_p0_failed(checks)
        tables[table] = df
    return tables


def build_gold_signals(
    spark: SparkSession, silver: dict[str, DataFrame], as_of_date: str
) -> dict[str, DataFrame]:
    """Tính 4 bảng signal từ các bảng Silver, chỉ dùng dữ liệu đến hết `as_of_date`."""
    tables, _ = _build_gold_signals_with_base(spark, silver, as_of_date, cache_base=False)
    return tables


def evaluate_gold_dq(
    spark: SparkSession,
    tables: dict[str, DataFrame],
) -> GoldDQResult:
    """Chạy bộ kiểm tra DQ P0/P1 cho 4 bảng Gold; trả về `GoldDQResult`."""
    counts: dict[str, int] = {}
    checks: list[dict[str, object]] = []
    unknown_counts: dict[str, int] = {}

    for table, key in GOLD_PRIMARY_KEYS.items():
        target = f"gold.{table}"
        enum_specs = _ENUM_SPECS[table]
        range_exprs = _RANGE_VIOLATION_SPECS[table]

        exprs = [
            "COUNT(*) AS n",
            f"COALESCE(SUM(CASE WHEN as_of_date IS NULL OR {key} IS NULL THEN 1 ELSE 0 END), 0)"
            " AS null_pk",
            f"COUNT({key}) - COUNT(DISTINCT {key}) AS dup_pk",
        ]
        if enum_specs:
            enum_cond = " OR ".join(
                _enum_violation_expr(col, vals, nullable) for col, vals, nullable in enum_specs
            )
            exprs.append(f"COALESCE(SUM(CASE WHEN {enum_cond} THEN 1 ELSE 0 END), 0) AS bad_enum")
        range_cond = " OR ".join(f"({cond})" for cond in range_exprs)
        exprs.append(f"COALESCE(SUM(CASE WHEN {range_cond} THEN 1 ELSE 0 END), 0) AS bad_range")

        if table == "customer_signals":
            exprs.append(
                "COALESCE(SUM(CASE WHEN customer_sector = 'unknown' THEN 1 ELSE 0 END), 0)"
                " AS unknown_cnt"
            )
        elif table == "product_signals":
            exprs.append(
                "COALESCE(SUM(CASE WHEN category = 'unknown' THEN 1 ELSE 0 END), 0) AS unknown_cnt"
            )

        row = tables[table].selectExpr(*exprs).first()
        n = int(row["n"] or 0)
        null_pk = int(row["null_pk"] or 0)
        dup_pk = int(row["dup_pk"] or 0)
        bad_range = int(row["bad_range"] or 0)
        counts[table] = n

        checks.append(
            make_dq_check(
                "non_empty_table",
                target,
                "P0",
                n > 0,
                0 if n > 0 else 1,
                f"Table has {n} row(s).",
            )
        )
        checks.append(
            make_dq_check(
                "null_primary_key",
                target,
                "P0",
                null_pk == 0,
                null_pk,
                f"Found {null_pk} row(s) with NULL (as_of_date, {key}).",
            )
        )
        checks.append(
            make_dq_check(
                "pk_unique",
                target,
                "P0",
                dup_pk == 0,
                dup_pk,
                f"Found {dup_pk} duplicate non-null {key} row(s).",
            )
        )
        if enum_specs:
            bad_enum = int(row["bad_enum"] or 0)
            enum_cols = ", ".join(col for col, _, _ in enum_specs)
            checks.append(
                make_dq_check(
                    "enum_domain_valid",
                    target,
                    "P0",
                    bad_enum == 0,
                    bad_enum,
                    f"Found {bad_enum} row(s) violating enum domain on [{enum_cols}].",
                )
            )
        checks.append(
            make_dq_check(
                "value_range_valid",
                target,
                "P0",
                bad_range == 0,
                bad_range,
                f"Found {bad_range} row(s) violating NOT NULL or numeric CHECK bounds.",
            )
        )

        if table in {"customer_signals", "product_signals"}:
            unknown_counts[table] = int(row["unknown_cnt"] or 0)

    # P0 kiểm tra chéo bảng.
    gold_money = Decimal(
        str(tables["customer_signals"].selectExpr("COALESCE(SUM(monetary_total), 0)").first()[0])
    )
    silver_money = Decimal(
        str(
            spark.sql(
                "SELECT COALESCE(SUM(i.price), 0) "
                "FROM g_items i "
                "JOIN g_orders o USING (order_id) "
                "WHERE o.delivered_ts IS NOT NULL"
            ).first()[0]
        )
    )
    money_diff = gold_money - silver_money
    checks.append(
        make_dq_check(
            "monetary_reconcile_silver",
            "gold.customer_signals",
            "P0",
            gold_money == silver_money,
            0 if gold_money == silver_money else 1,
            f"gold={gold_money}, silver={silver_money}, diff={money_diff}.",
        )
    )

    missing_customers = (
        tables["order_signals"]
        .select("customer_unique_id")
        .join(
            tables["customer_signals"].select("customer_unique_id"),
            on="customer_unique_id",
            how="left_anti",
        )
        .count()
    )
    checks.append(
        make_dq_check(
            "orders_customer_fk_coverage",
            "gold.order_signals",
            "P0",
            missing_customers == 0,
            missing_customers,
            (f"Found {missing_customers} order(s) missing customer_unique_id in customer_signals."),
        )
    )

    missing_sellers = (
        tables["product_signals"]
        .select("main_seller_id")
        .join(
            tables["seller_signals"].selectExpr("seller_id AS main_seller_id"),
            on="main_seller_id",
            how="left_anti",
        )
        .count()
    )
    checks.append(
        make_dq_check(
            "products_main_seller_fk_coverage",
            "gold.product_signals",
            "P0",
            missing_sellers == 0,
            missing_sellers,
            (
                f"Found {missing_sellers} product(s) with NULL or missing main_seller_id "
                "in seller_signals."
            ),
        )
    )

    # P1 cảnh báo thông tin (không làm fail pipeline).
    cust_n = counts["customer_signals"]
    unknown_cust = unknown_counts["customer_signals"]
    cust_share = (unknown_cust / cust_n) if cust_n else 0.0
    checks.append(
        make_dq_check(
            "unknown_sector_share",
            "gold.customer_signals",
            "P1",
            True,
            unknown_cust,
            (
                f"{unknown_cust}/{cust_n} ({cust_share:.2%}) customer(s) "
                "have customer_sector='unknown'."
            ),
        )
    )

    prod_n = counts["product_signals"]
    unknown_prod = unknown_counts["product_signals"]
    prod_share = (unknown_prod / prod_n) if prod_n else 0.0
    checks.append(
        make_dq_check(
            "unknown_category_share",
            "gold.product_signals",
            "P1",
            True,
            unknown_prod,
            f"{unknown_prod}/{prod_n} ({prod_share:.2%}) product(s) have category='unknown'.",
        )
    )

    return GoldDQResult(counts=counts, checks=checks, total_gmv_brl=gold_money)


def check_gold_signals(spark: SparkSession, tables: dict[str, DataFrame]) -> dict[str, int]:
    """Kiểm tra DQ P0 cho 4 bảng Gold; raise ValueError nếu có check P0 fail."""
    result = evaluate_gold_dq(spark, tables)
    _raise_if_p0_failed(result.checks)
    return result.counts


def _drop_staging_tables_best_effort(cfg: Settings, table_names: Sequence[str]) -> None:
    """Best-effort cleanup of run-scoped staging tables after a failed Gold load."""
    if not table_names:
        return
    try:
        with get_connection(cfg) as cleanup_conn:
            if hasattr(cleanup_conn, "autocommit"):
                cleanup_conn.autocommit = True
            with cleanup_conn.cursor() as cleanup_cur:
                for name in table_names:
                    cleanup_cur.execute(
                        sql.SQL("DROP TABLE IF EXISTS staging.{}").format(sql.Identifier(name))
                    )
            if not getattr(cleanup_conn, "autocommit", False):
                cleanup_conn.commit()
    except Exception as exc:
        logger.warning(
            "[Gold] Best-effort staging cleanup failed for %s: %s",
            ", ".join(table_names),
            exc,
        )


def load_gold_to_postgres(
    tables: Mapping[str, DataFrame],
    as_of_date: str,
    settings: Settings | None = None,
    *,
    run_id: str | None = None,
    dataset_version: str | None = None,
    total_gmv_brl: Decimal | None = None,
    expected_counts: Mapping[str, int] | None = None,
    expected_totals: Mapping[str, Mapping[str, Decimal]] | None = None,
    tracer: StepTracer | None = None,
    checks_out: list[dict[str, object]] | None = None,
) -> dict[str, int]:
    """Ghi 4 bảng Gold qua `staging.*` rồi thay thế nguyên tử snapshot `as_of_date` trong PostgreSQL.

    Có `expected_totals` thì so tổng từng signal trong PostgreSQL với Spark trước khi commit.
    """
    cfg = settings or get_settings()
    trace = tracer or StepTracer(run_id or "manual")
    cutoff = date.fromisoformat(as_of_date)

    missing = [table for table in GOLD_TABLE_COLUMNS if table not in tables]
    if missing:
        raise ValueError(f"Missing Gold DataFrame(s) for PostgreSQL load: {', '.join(missing)}")

    suffix = _staging_suffix(run_id)
    staging_tables = {table: f"{table}__{suffix}" for table in GOLD_TABLE_COLUMNS}
    resolved_version = dataset_version or cfg.dataset_version
    resolved_run_id = run_id or f"manual_{suffix}"

    written_staging: list[str] = []
    committed = False
    loaded_counts: dict[str, int] = {}

    try:
        # Bước 1: ghi dữ liệu staging theo từng run bằng JDBC (chưa đụng tới bảng serving `gold.*`).
        for table, cols in GOLD_TABLE_COLUMNS.items():
            staging_name = staging_tables[table]
            written_staging.append(staging_name)
            with trace.step("load", f"staging.{table}"):
                write_pg(
                    tables[table].select(*cols),
                    f"staging.{staging_name}",
                    mode="overwrite",
                    truncate=False,
                    settings=cfg,
                )

        # Bước 2: hoán đổi cả 4 bảng + cập nhật snapshot_registry trong 1 transaction có lock.
        with trace.step("load", "swap_snapshot") as step, get_connection(cfg) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT pg_advisory_xact_lock(hashtext(%s))",
                    (_STAGING_ADVISORY_LOCK_KEY,),
                )
                for table, cols in GOLD_TABLE_COLUMNS.items():
                    staging_ident = sql.Identifier(staging_tables[table])
                    # Đơn hàng gần như không đổi sau khi giao nên chỉ giữ snapshot mới nhất.
                    operator = "<=" if table in LATEST_ONLY_TABLES else "="
                    cur.execute(
                        sql.SQL("DELETE FROM gold.{} WHERE as_of_date {} %s").format(
                            sql.Identifier(table), sql.SQL(operator)
                        ),
                        (cutoff,),
                    )
                    cols_sql = sql.SQL(", ").join(sql.Identifier(col) for col in cols)
                    cur.execute(
                        sql.SQL("INSERT INTO gold.{} ({}) SELECT {} FROM staging.{}").format(
                            sql.Identifier(table),
                            cols_sql,
                            cols_sql,
                            staging_ident,
                        )
                    )
                    rowcount = cur.rowcount
                    loaded_counts[table] = (
                        int(rowcount) if rowcount is not None and rowcount >= 0 else 0
                    )
                    cur.execute(sql.SQL("DROP TABLE IF EXISTS staging.{}").format(staging_ident))

                if expected_counts is not None:
                    for table in GOLD_TABLE_COLUMNS:
                        if loaded_counts.get(table) != expected_counts.get(table):
                            raise RuntimeError(
                                f"PostgreSQL row count mismatch for gold.{table}: "
                                f"expected {expected_counts.get(table)}, "
                                f"loaded {loaded_counts.get(table)}"
                            )

                if expected_totals is not None:
                    total_checks = []
                    for table, expected in expected_totals.items():
                        exprs = ", ".join(t.after for t in SIGNAL_TOTALS[table])
                        cur.execute(
                            f"SELECT {exprs} FROM gold.{table} WHERE as_of_date = %s", (cutoff,)
                        )
                        values = cur.fetchone() or ()
                        actual = {
                            t.signal: as_number(value)
                            for t, value in zip(SIGNAL_TOTALS[table], values, strict=True)
                        }
                        total_checks.append(
                            compare_totals("load_keeps_signals", f"gold.{table}", expected, actual)
                        )
                    tagged = trace.record_checks(total_checks, "load")
                    if checks_out is not None:
                        checks_out.extend(tagged)
                    _raise_if_p0_failed(total_checks)
                step.rows_out = sum(loaded_counts.values())

                if total_gmv_brl is not None:
                    resolved_gmv = Decimal(str(total_gmv_brl))
                else:
                    cur.execute(
                        "SELECT COALESCE(SUM(monetary_total), 0) "
                        "FROM gold.customer_signals WHERE as_of_date = %s",
                        (cutoff,),
                    )
                    gmv_row = cur.fetchone()
                    resolved_gmv = Decimal(str(gmv_row[0])) if gmv_row else Decimal("0")

                cur.execute(
                    """
                    INSERT INTO gold.snapshot_registry (
                        as_of_date, dataset_version, run_id, loaded_at,
                        customer_rows, order_rows, product_rows, seller_rows, total_gmv_brl
                    ) VALUES (%s, %s, %s, (NOW() AT TIME ZONE 'utc'), %s, %s, %s, %s, %s)
                    ON CONFLICT (as_of_date) DO UPDATE SET
                        dataset_version = EXCLUDED.dataset_version,
                        run_id = EXCLUDED.run_id,
                        loaded_at = EXCLUDED.loaded_at,
                        customer_rows = EXCLUDED.customer_rows,
                        order_rows = EXCLUDED.order_rows,
                        product_rows = EXCLUDED.product_rows,
                        seller_rows = EXCLUDED.seller_rows,
                        total_gmv_brl = EXCLUDED.total_gmv_brl
                    """,
                    (
                        cutoff,
                        resolved_version,
                        resolved_run_id,
                        loaded_counts["customer_signals"],
                        loaded_counts["order_signals"],
                        loaded_counts["product_signals"],
                        loaded_counts["seller_signals"],
                        resolved_gmv,
                    ),
                )
            conn.commit()
            committed = True
    except BaseException:
        if not committed and written_staging:
            _drop_staging_tables_best_effort(cfg, written_staging)
        raise

    # Bước 3: cập nhật thống kê planner sau khi commit (best-effort, không làm fail quá trình nạp).
    try:
        with get_connection(cfg) as analyze_conn:
            if hasattr(analyze_conn, "autocommit"):
                analyze_conn.autocommit = True
            with analyze_conn.cursor() as analyze_cur:
                for table in (*GOLD_TABLE_COLUMNS, "snapshot_registry"):
                    analyze_cur.execute(sql.SQL("ANALYZE gold.{}").format(sql.Identifier(table)))
            if not getattr(analyze_conn, "autocommit", False):
                analyze_conn.commit()
    except Exception as exc:
        logger.warning("[Gold] Post-load ANALYZE failed (non-fatal): %s", exc)

    return loaded_counts


def run_gold_signals(
    spark: SparkSession,
    dataset_version: str | None = None,
    as_of_date: str | None = None,
    settings: Settings | None = None,
    load_pg: bool = True,
    log_dq: bool = True,
    run_id: str | None = None,
    silver_base_uri: str | None = None,
    gold_base_uri: str | None = None,
    *,
    metrics_only: bool = False,
    post_pg_load: Callable[[], None] | None = None,
) -> dict[str, int]:
    """Đọc Silver, tính 15 signal, chạy DQ, nạp PostgreSQL (tuỳ chọn) và ghi MinIO Parquet.

    `metrics_only`: chỉ tính và lưu số tổng hợp của tháng, không lưu bảng signal.
    """
    cfg = settings or get_settings()
    load_pg = load_pg and not metrics_only
    cutoff = date.fromisoformat(as_of_date or cfg.as_of_date).isoformat()
    ver = dataset_version or cfg.dataset_version
    if load_pg:
        ensure_serving_version(ver)
    resolved_run_id = run_id or generate_run_id("gold")
    started_at = time.monotonic()

    tables: dict[str, DataFrame] = {}
    base_dfs: list[DataFrame] = []
    counts: dict[str, int] = {}
    pg_counts: dict[str, int] = {}
    dq_checks: list[dict[str, object]] = []
    signal_totals: dict[str, dict[str, Decimal]] = {}
    dq_run_started = False

    if log_dq:
        start_pipeline_run(
            run_id=resolved_run_id,
            dataset_version=ver,
            ingest_mode="gold_batch",
            as_of_date=cutoff,
            settings=cfg,
        )
        dq_run_started = True
    tracer = StepTracer(resolved_run_id, cfg, to_database=log_dq)

    try:
        silver_root = cfg.layer_root("silver", dataset_version=ver, base_uri=silver_base_uri)
        logger.info(
            "[Gold] run_id=%s [1/5] Reading %d Silver input table(s) from %s (as_of=%s).",
            resolved_run_id,
            len(SILVER_INPUTS),
            silver_root,
            cutoff,
        )
        silver = {}
        for name in SILVER_INPUTS:
            with tracer.step("read", f"silver.{name}") as step:
                silver[name] = spark.read.parquet(
                    cfg.lake_uri("silver", name, dataset_version=ver, base_uri=silver_base_uri)
                )
                step.rows_out, checks = check_input(silver[name], name)
                dq_checks.extend(tracer.record_checks(checks, "read"))
                _raise_if_p0_failed(checks)
        with tracer.step("read", "silver.orders_vs_items"):
            checks = check_input_money(silver)
            dq_checks.extend(tracer.record_checks(checks, "read"))
            _raise_if_p0_failed(checks)

        logger.info(
            "[Gold] run_id=%s [2/5] Computing Gold signal tables (cached base views) for as_of=%s.",
            resolved_run_id,
            cutoff,
        )
        raw_tables, base_dfs = _build_gold_signals_with_base(
            spark,
            silver,
            cutoff,
            cache_base=True,
            tracer=tracer,
            checks_out=dq_checks,
            totals_out=signal_totals,
        )
        for name, df in raw_tables.items():
            tables[name] = df.cache()

        logger.info("[Gold] run_id=%s [3/5] Running Gold DQ checks.", resolved_run_id)
        with tracer.step("merge", "dq_checks") as step:
            dq_result = evaluate_gold_dq(spark, tables)
            counts = dq_result.counts
            step.rows_out = sum(counts.values())
            dq_checks.extend(tracer.record_checks(dq_result.checks, "merge"))
            _raise_if_p0_failed(dq_result.checks)

        if load_pg:
            logger.info(
                "[Gold] run_id=%s [4/5] Loading Gold snapshot into PostgreSQL (as_of=%s).",
                resolved_run_id,
                cutoff,
            )
            pg_counts = load_gold_to_postgres(
                tables,
                cutoff,
                settings=cfg,
                run_id=resolved_run_id,
                dataset_version=ver,
                total_gmv_brl=dq_result.total_gmv_brl,
                expected_counts=counts,
                expected_totals=signal_totals,
                tracer=tracer,
                checks_out=dq_checks,
            )

        logger.info(
            "[Gold] run_id=%s [5/5] Writing Gold Parquet tables to MinIO (as_of=%s).",
            resolved_run_id,
            cutoff,
        )
        for table, df in tables.items() if not metrics_only else ():
            base_table_uri = cfg.lake_uri(
                "gold", table, dataset_version=ver, base_uri=gold_base_uri
            )
            uri = f"{base_table_uri}/as_of={cutoff}"
            with tracer.step("export", table) as step:
                df.select(*GOLD_TABLE_COLUMNS[table]).coalesce(1).write.mode("overwrite").parquet(
                    uri
                )
                step.rows_out = counts[table]
            logger.info(
                "[Gold] run_id=%s %s rows=%d uri=%s",
                resolved_run_id,
                table,
                counts[table],
                uri,
            )

        if load_pg and post_pg_load is not None:
            with tracer.step("load", "location_ref"):
                post_pg_load()

        if log_dq:
            month_checks = compare_snapshot(
                spark, tables, ver, cutoff, resolved_run_id, tracer, cfg
            )
            dq_checks.extend(tracer.record_checks(month_checks, "compare"))

        elapsed_s = time.monotonic() - started_at
        if dq_run_started:
            finalize_dq_run(
                stage="Gold",
                run_id=resolved_run_id,
                checks=dq_checks,
                elapsed_s=elapsed_s,
                settings=cfg,
                orders_count=counts.get("order_signals"),
                customers_count=counts.get("customer_signals"),
                warn_on_p0_fail=False,
                detail=f"as_of={cutoff}, load_pg={load_pg}",
            )
            dq_run_started = False

        summary_rows = []
        for table in GOLD_TABLE_COLUMNS:
            table_p0 = [
                chk
                for chk in dq_checks
                if chk["target_table"] == f"gold.{table}" and chk["severity"] == "P0"
            ]
            p0_failed = sum(1 for chk in table_p0 if not chk["passed"])
            p0_status = f"{len(table_p0) - p0_failed}/{len(table_p0)} PASS"
            pg_val = f"{pg_counts[table]:,}" if load_pg else "skipped"
            summary_rows.append([table, f"{counts[table]:,}", pg_val, p0_status])
        logger.info(
            "\n%s",
            format_summary_table(
                title=(
                    f"[Gold] Run Summary | run_id={resolved_run_id} | version={ver} "
                    f"| as_of={cutoff} | elapsed={elapsed_s:.2f}s"
                ),
                headers=("Table", "Rows", "PG Loaded", "DQ P0"),
                rows=summary_rows,
                right_align={1, 2},
            ),
        )
        p1_checks = [chk for chk in dq_checks if chk["severity"] == "P1"]
        if p1_checks:
            p1_summary = "; ".join(
                f"{chk['target_table']}.{chk['rule_name']}: {chk['details']}" for chk in p1_checks
            )
            logger.info("[Gold] run_id=%s P1 info: %s", resolved_run_id, p1_summary)
    except BaseException as exc:
        elapsed_s = time.monotonic() - started_at
        failed = tracer.failed_step
        failed_at = (
            f", failed_at={failed.phase}/{failed.name}, cause={failed.error_cause}"
            if failed
            else ""
        )
        if dq_run_started:
            record_dq_failure(
                stage="Gold",
                run_id=resolved_run_id,
                error=exc,
                elapsed_s=elapsed_s,
                settings=cfg,
                checks=dq_checks,
                orders_count=counts.get("order_signals"),
                customers_count=counts.get("customer_signals"),
                context_detail=f"as_of={cutoff}{failed_at}",
            )
        raise
    finally:
        tracer.close()
        for df in tables.values():
            df.unpersist()
        for base_df in base_dfs:
            base_df.unpersist()

    return counts


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Tính 15 signal M2 từ Silver, ghi Parquet lên MinIO và nạp PostgreSQL."
    )
    parser.add_argument("--dataset-version", default=None)
    parser.add_argument("--as-of-date", default=None, help="Ngày mốc, mặc định AS_OF_DATE.")
    parser.add_argument(
        "--backfill-months",
        type=int,
        default=0,
        help="Chạy thêm N mốc cuối tháng trước ngày mốc, từ cũ tới mới, để có lịch sử so sánh.",
    )
    parser.add_argument(
        "--backfill-full",
        action="store_true",
        help="Lưu cả bảng signal của các tháng chạy bù, mặc định chỉ lưu số tổng hợp.",
    )
    parser.add_argument(
        "--skip-pg-load",
        action="store_true",
        help="Chỉ ghi Parquet lên MinIO, bỏ qua nạp PostgreSQL gold.*.",
    )
    parser.add_argument(
        "--skip-dq-log",
        action="store_true",
        help="Bỏ qua ghi log DQ vào PostgreSQL dq.*.",
    )
    parser.add_argument(
        "--skip-migrate",
        action="store_true",
        help="Bỏ qua chạy yoyo PostgreSQL migrations.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    configure_logging()
    install_sigterm_handler("Gold")
    cfg = get_settings()
    if not args.skip_pg_load:
        ensure_serving_version(args.dataset_version or cfg.dataset_version)
    if (not args.skip_pg_load or not args.skip_dq_log) and not args.skip_migrate:
        apply_migrations(settings=cfg)
    spark = get_spark("gold-signals", settings=cfg)
    try:
        as_of = args.as_of_date or cfg.as_of_date
        for snapshot_date in [*month_ends(as_of, args.backfill_months), as_of]:
            run_gold_signals(
                spark,
                dataset_version=args.dataset_version,
                as_of_date=snapshot_date,
                settings=cfg,
                load_pg=not args.skip_pg_load,
                log_dq=not args.skip_dq_log,
                metrics_only=snapshot_date != as_of and not args.backfill_full,
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

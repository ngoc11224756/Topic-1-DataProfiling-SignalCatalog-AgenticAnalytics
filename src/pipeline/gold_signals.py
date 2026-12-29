"""Tầng Gold: tính 15 signal của M2 từ Silver, ghi Parquet lên MinIO.

Định nghĩa từng signal xem `docs/m2/signal_catalog.md`. Mỗi profiling là một bảng:
`customer_signals` (4), `order_signals` (3), `product_signals` (5), `seller_signals` (3).

Chưa nối vào `run_all.py` và chưa nạp PostgreSQL.

Usage:
    python -m src.pipeline.gold_signals --dataset-version kaggle_v1
"""

from __future__ import annotations

import argparse
from datetime import date
from typing import TYPE_CHECKING

from src.common.config import Settings, get_settings
from src.common.logging_utils import configure_logging, get_logger
from src.common.spark_pg import get_spark

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = get_logger(__name__)

WINDOW_START = "2017-01-01"
MIN_LATE_HISTORY = 500  # số đơn đã giao tối thiểu để tính tỷ lệ trễ chung của sàn
SILVER_INPUTS = ("orders", "order_items", "order_payments", "order_reviews", "products")

# Khoá chính và các signal của từng bảng Gold.
GOLD_TABLES: dict[str, tuple[str, tuple[str, ...]]] = {
    "customer_signals": (
        "customer_unique_id",
        ("monetary_total", "customer_sector", "installment_preference", "customer_status"),
    ),
    "order_signals": (
        "order_id",
        ("basket_type", "region_late_risk", "days_to_promise_at_handover"),
    ),
    "product_signals": (
        "product_id",
        (
            "product_recent_orders",
            "product_growth",
            "category_growth",
            "category_season",
            "product_early_bad_reviews",
        ),
    ),
    "seller_signals": (
        "seller_id",
        ("seller_order_drop", "seller_first_30d_orders", "seller_prior_bad_rate"),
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

CUSTOMER_SQL = f"""
    WITH main_item AS (  -- ngành của đơn là ngành của món đắt nhất
        SELECT order_id, {SECTOR_SQL} AS sector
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
        SELECT customer_unique_id, order_id, delivered_ts,
               COALESCE(is_bad = 1, FALSE) OR COALESCE(is_late, FALSE) AS has_problem,
               FLOOR((unix_timestamp({{t0}}) - 1 - unix_timestamp(delivered_ts)) / 86400) AS days_since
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
    )
    SELECT customer_unique_id, m.monetary_total, s.customer_sector, p.installment_preference,
           CASE
               WHEN l.delivered_ts IS NULL THEN 'wait'
               WHEN l.has_problem AND l.days_since <= 60 THEN 'needs_care'
               WHEN l.days_since < 14 THEN 'wait'
               WHEN l.days_since <= 60 THEN 'ready_to_reoffer'
               ELSE 'dormant'
           END AS customer_status,
           CAST(c.monthly AS DECIMAL(12, 2)) AS last_monthly_payment,
           CAST(l.days_since AS INT) AS days_since_delivery
    FROM money m
    JOIN sector s USING (customer_unique_id)
    JOIN pay p USING (customer_unique_id)
    JOIN last_order l USING (customer_unique_id)
    LEFT JOIN card c ON c.order_id = l.order_id
"""

ORDER_SQL = """
    WITH months AS (
        SELECT DISTINCT date_trunc('MONTH', order_purchase_ts) AS m FROM g_orders
    ),
    state_hist AS (  -- mọi đơn đã giao trước tháng đặt hàng
        SELECT months.m, h.customer_state, SUM(CAST(h.is_late AS INT)) AS n_late, COUNT(*) AS n
        FROM months JOIN g_orders h ON h.delivered_ts < months.m
        WHERE h.is_late IS NOT NULL
        GROUP BY months.m, h.customer_state
    ),
    overall AS (
        SELECT m, SUM(n_late) / SUM(n) AS rate FROM state_hist
        GROUP BY m HAVING SUM(n) >= {min_history}
    ),
    risk AS (  -- làm mượt: bang ít đơn được kéo về tỷ lệ chung của sàn (m = 20)
        SELECT s.m, s.customer_state, (s.n_late + 20 * a.rate) / (s.n + 20) AS rate
        FROM state_hist s JOIN overall a USING (m)
    )
    SELECT o.order_id,
           CASE WHEN o.distinct_seller_count >= 2 THEN 'multi_seller'
                WHEN o.item_count >= 2 THEN 'multi_item_same_seller'
                ELSE '1_item' END AS basket_type,
           CASE WHEN r.rate > a.rate THEN 'high_risk'
                WHEN a.rate IS NOT NULL THEN 'low_risk' END AS region_late_risk,
           CASE WHEN NOT o.has_timestamp_anomaly
                THEN datediff(CAST(o.order_estimated_ts AS DATE), CAST(o.carrier_ts AS DATE))
           END AS days_to_promise_at_handover,
           CAST(COALESCE(r.rate, a.rate) AS DECIMAL(5, 4)) AS region_late_rate_prior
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
        SELECT product_id, MAX(cat) AS cat
        FROM g_items GROUP BY product_id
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
    SELECT product_id, c.n28 AS product_recent_orders,
           CASE WHEN t.growth >= t.q[1] THEN 'surging'
                WHEN t.growth <= t.q[0] THEN 'cooling'
                WHEN t.growth IS NOT NULL THEN 'steady' END AS product_growth,
           CASE WHEN g.ratio >= g.q[1] THEN 'growing'
                WHEN g.ratio <= g.q[0] THEN 'declining'
                WHEN g.ratio IS NOT NULL THEN 'stable' END AS category_growth,
           s.events AS category_season,
           e.n_bad AS product_early_bad_reviews,
           COALESCE(p.cat, 'unknown') AS category
    FROM cnt c
    JOIN prod p USING (product_id)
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
    SELECT seller_id,
           CASE WHEN c.base30 >= 5 THEN CAST(1 - c.n30 / c.base30 AS DECIMAL(8, 4)) END
               AS seller_order_drop,
           c.d30 AS seller_first_30d_orders,
           CAST(b.bad_rate AS DECIMAL(5, 4)) AS seller_prior_bad_rate,
           CAST(FLOOR((unix_timestamp({t0}) - 1 - unix_timestamp(c.first_ts)) / 86400) AS INT)
               AS seller_age_days,
           c.first_ts < TIMESTAMP '2017-02-01' AS is_first_order_left_censored
    FROM cnt c LEFT JOIN bad b USING (seller_id)
"""

SIGNAL_SQL = {
    "customer_signals": CUSTOMER_SQL,
    "order_signals": ORDER_SQL,
    "product_signals": PRODUCT_SQL,
    "seller_signals": SELLER_SQL,
}


def build_gold_signals(
    spark: SparkSession, silver: dict[str, DataFrame], as_of_date: str
) -> dict[str, DataFrame]:
    """Tính 4 bảng signal từ các bảng Silver, chỉ dùng dữ liệu đến hết `as_of_date`."""
    cutoff = date.fromisoformat(as_of_date)
    events = " UNION ALL ".join(
        f"SELECT '{name}' AS event, TIMESTAMP '{day}' AS day" for name, day in SEASON_EVENTS
    )
    params = {
        "t0": f"(TIMESTAMP '{cutoff}' + INTERVAL 1 DAY)",
        "window_start": WINDOW_START,
        "events": events,
        "min_history": MIN_LATE_HISTORY,
    }
    for name in SILVER_INPUTS:
        silver[name].createOrReplaceTempView(name)
    for view, sql in BASE_VIEWS:
        spark.sql(sql.format(**params)).createOrReplaceTempView(view)

    return {
        table: spark.sql(
            f"SELECT DATE '{cutoff}' AS as_of_date, s.* FROM ({sql.format(**params)}) s"
        )
        for table, sql in SIGNAL_SQL.items()
    }


def check_gold_signals(spark: SparkSession, tables: dict[str, DataFrame]) -> dict[str, int]:
    """Kiểm tra khoá không trùng và tổng tiền khớp Silver; trả về số dòng từng bảng."""
    counts: dict[str, int] = {}
    for table, (key, _) in GOLD_TABLES.items():
        row = tables[table].selectExpr("COUNT(*) AS n", f"COUNT(DISTINCT {key}) AS k").first()
        if row["n"] != row["k"]:
            raise ValueError(f"{table}: {row['n'] - row['k']} dòng trùng khoá {key}")
        counts[table] = row["n"]

    gold = tables["customer_signals"].selectExpr("COALESCE(SUM(monetary_total), 0)").first()[0]
    silver = spark.sql(
        "SELECT COALESCE(SUM(items_price_total), 0) FROM g_orders WHERE delivered_ts IS NOT NULL"
    ).first()[0]
    if gold != silver:
        raise ValueError(f"monetary_total lệch Silver: gold={gold}, silver={silver}")
    return counts


def run_gold_signals(
    spark: SparkSession,
    dataset_version: str | None = None,
    as_of_date: str | None = None,
    settings: Settings | None = None,
) -> dict[str, int]:
    """Đọc Silver, tính 15 signal, kiểm tra rồi ghi `gold/<version>/<bảng>/as_of=<ngày mốc>`."""
    cfg = settings or get_settings()
    cutoff = as_of_date or cfg.as_of_date
    silver = {
        name: spark.read.parquet(cfg.lake_uri("silver", name, dataset_version))
        for name in SILVER_INPUTS
    }
    tables = {k: df.cache() for k, df in build_gold_signals(spark, silver, cutoff).items()}
    counts = check_gold_signals(spark, tables)
    for table, df in tables.items():
        uri = f"{cfg.lake_uri('gold', table, dataset_version)}/as_of={cutoff}"
        df.coalesce(1).write.mode("overwrite").parquet(uri)
        logger.info("[Gold] %s rows=%d uri=%s", table, counts[table], uri)
    return counts


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Tính 15 signal M2 từ Silver, ghi lên MinIO.")
    parser.add_argument("--dataset-version", default=None)
    parser.add_argument("--as-of-date", default=None, help="Ngày mốc, mặc định AS_OF_DATE.")
    args = parser.parse_args(argv)

    configure_logging()
    spark = get_spark("gold-signals")
    try:
        run_gold_signals(spark, args.dataset_version, args.as_of_date)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

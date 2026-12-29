"""Tầng Gold: tính 15 signal của M2 từ Silver, ghi Parquet lên MinIO.

Định nghĩa từng signal xem `docs/m2/signal_catalog.md`. Mỗi profiling là một bảng:
`customer_signals` (4), `order_signals` (3), `product_signals` (5), `seller_signals` (3).

Chưa nối vào `run_all.py` và chưa nạp PostgreSQL (cần thêm migration tạo bảng `gold.*`).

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
SILVER_INPUTS = ("orders", "order_items", "order_reviews", "products")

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

# Gộp danh mục tiếng Anh của Olist thành 8 ngành; 'office_furniture' xét trước nhóm nội thất.
SECTOR_SQL = """
    CASE
        WHEN cat IS NULL THEN 'unknown'
        WHEN cat = 'office_furniture'
          OR cat RLIKE '^(industry_commerce|agro_industry|signaling_and_security|construction_tools)'
          OR cat = 'security_and_services' THEN 'van_phong_cong_nghiep'
        WHEN cat RLIKE '^(bed_bath_table|furniture_|housewares|home_comfort|kitchen_|la_cuisine)'
          OR cat IN ('flowers', 'christmas_supplies', 'party_supplies', 'garden_tools',
                     'home_construction') THEN 'nha_cua'
        WHEN cat RLIKE '^(health_beauty|perfumery|diapers|food|drinks)' THEN 'cham_soc_ca_nhan'
        WHEN cat RLIKE '^(fashion_|watches_gifts|luggage_)' THEN 'thoi_trang'
        WHEN cat RLIKE '^(computers|electronics|telephony|fixed_telephony|tablets|home_appliances|small_appliances|air_conditioning|portable_kitchen)'
          OR cat IN ('audio', 'consoles_games', 'pc_gamer', 'cine_photo') THEN 'cong_nghe'
        WHEN cat IN ('pet_shop', 'baby', 'toys') THEN 'me_be_thu_cung'
        WHEN cat = 'auto' THEN 'o_to'
        ELSE 'the_thao_giai_tri'
    END
"""

# Các bước dùng chung. `t0` là đầu ngày sau ngày mốc: mọi sự kiện phải xảy ra trước `t0`.
BASE_VIEWS: tuple[tuple[str, str], ...] = (
    (
        # Đơn hợp lệ; ngày giao và cờ trễ chỉ dùng khi đơn đã giao tính đến ngày mốc.
        "g_orders",
        """
        SELECT o.order_id, o.customer_unique_id, o.customer_state, o.order_purchase_ts,
               o.order_estimated_ts, o.item_count, o.distinct_seller_count, o.items_price_total,
               o.payment_total, o.max_installments, o.primary_payment_type, o.has_timestamp_anomaly,
               CASE WHEN o.order_carrier_ts < {t0} THEN o.order_carrier_ts END AS carrier_ts,
               CASE WHEN o.order_delivered_ts < {t0} THEN o.order_delivered_ts END AS delivered_ts,
               CASE WHEN o.order_delivered_ts < {t0} THEN o.is_delivered_late END AS is_late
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
               max_by(CAST(review_score <= 2 AS INT), struct(review_answer_ts, review_id)) AS is_bad
        FROM order_reviews
        WHERE review_answer_ts < {t0} AND NOT has_review_before_purchase AND review_score IS NOT NULL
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
                   WHEN g.primary_payment_type = 'credit_card' AND g.max_installments >= 6 THEN 'gop_dai'
                   WHEN g.primary_payment_type = 'credit_card' AND g.max_installments >= 2 THEN 'gop_ngan'
                   WHEN g.primary_payment_type = 'credit_card' THEN 'tra_mot_lan'
                   WHEN g.primary_payment_type = 'boleto' THEN 'boleto'
                   ELSE 'khac'
               END AS pay_style
        FROM g_orders g
        JOIN main_item m USING (order_id)
        LEFT JOIN g_reviews r USING (order_id)
    ),
    money AS (
        SELECT customer_unique_id,
               CAST(COALESCE(SUM(CASE WHEN delivered_ts IS NOT NULL THEN items_price_total END), 0)
                    AS DECIMAL(12, 2)) AS monetary_total
        FROM o GROUP BY customer_unique_id
    ),
    sector AS (  -- ngành có nhiều đơn nhất, hoà thì lấy đơn gần nhất
        SELECT customer_unique_id, max_by(sector, struct(n, last_ts, sector)) AS customer_sector
        FROM (
            SELECT customer_unique_id, sector, COUNT(*) AS n, MAX(order_purchase_ts) AS last_ts
            FROM o GROUP BY customer_unique_id, sector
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
        SELECT customer_unique_id, delivered_ts, payment_total, max_installments,
               COALESCE(is_bad = 1, FALSE) OR COALESCE(is_late, FALSE) AS has_problem,
               FLOOR((unix_timestamp({{t0}}) - 1 - unix_timestamp(delivered_ts)) / 86400) AS days_since
        FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY customer_unique_id ORDER BY order_purchase_ts DESC, order_id) AS rn
            FROM o
        )
        WHERE rn = 1
    )
    SELECT customer_unique_id, m.monetary_total, s.customer_sector, p.installment_preference,
           CASE
               WHEN l.delivered_ts IS NULL THEN 'cho'
               WHEN l.has_problem AND l.days_since <= 60 THEN 'can_cham_soc'
               WHEN l.days_since < 14 THEN 'cho'
               WHEN l.days_since <= 60 THEN 'moi_lai'
               ELSE 'da_lau'
           END AS customer_status,
           CAST(l.payment_total / GREATEST(l.max_installments, 1) AS DECIMAL(12, 2))
               AS last_monthly_payment
    FROM money m
    JOIN sector s USING (customer_unique_id)
    JOIN pay p USING (customer_unique_id)
    JOIN last_order l USING (customer_unique_id)
"""

ORDER_SQL = """
    WITH months AS (
        SELECT DISTINCT date_trunc('MONTH', order_purchase_ts) AS m FROM g_orders
    ),
    state_rate AS (  -- tỷ lệ trễ của bang trong 12 tháng trước tháng đặt hàng
        SELECT months.m, h.customer_state,
               AVG(CAST(h.is_late AS INT)) AS late_rate
        FROM months
        JOIN g_orders h ON h.delivered_ts < months.m
                       AND h.order_purchase_ts >= months.m - INTERVAL 365 DAYS
        WHERE h.is_late IS NOT NULL
        GROUP BY months.m, h.customer_state
        HAVING COUNT(*) >= 30
    ),
    state_risk AS (
        SELECT s.*, late_rate >= percentile(late_rate, 0.5) OVER (PARTITION BY m) AS is_high
        FROM state_rate s
    )
    SELECT o.order_id,
           CASE WHEN o.distinct_seller_count >= 2 THEN 'nhieu_nguoi_ban'
                WHEN o.item_count >= 2 THEN 'nhieu_mon'
                ELSE 'mot_mon' END AS basket_type,
           CASE WHEN r.is_high THEN 'cao' WHEN NOT r.is_high THEN 'thap' END AS region_late_risk,
           CASE WHEN NOT o.has_timestamp_anomaly
                THEN datediff(CAST(o.order_estimated_ts AS DATE), CAST(o.carrier_ts AS DATE))
           END AS days_to_promise_at_handover,
           CAST(r.late_rate AS DECIMAL(5, 4)) AS region_late_rate_12m
    FROM g_orders o
    LEFT JOIN state_risk r
        ON r.customer_state = o.customer_state AND r.m = date_trunc('MONTH', o.order_purchase_ts)
"""

# Cửa sổ 3 tuần trước dịp lễ (Black Friday: đúng đợt giảm giá); mỗi dịp mới có một năm dữ liệu.
SEASON_EVENTS = (
    ("tre_em", "2017-09-21", "2017-10-08"),
    ("black_friday", "2017-11-23", "2017-11-28"),
    ("noel", "2017-12-04", "2017-12-21"),
)

PRODUCT_SQL = """
    WITH po AS (SELECT DISTINCT order_id, product_id, order_purchase_ts AS ts FROM g_items),
    co AS (SELECT DISTINCT order_id, cat, order_purchase_ts AS ts FROM g_items),
    prod AS (
        SELECT product_id, MAX(cat) AS cat, MIN(order_purchase_ts) AS first_ts
        FROM g_items GROUP BY product_id
    ),
    cnt AS (
        SELECT product_id,
               CAST(COUNT(CASE WHEN ts >= {t0} - INTERVAL 28 DAYS THEN 1 END) AS INT) AS n28,
               COUNT(CASE WHEN ts < {t0} - INTERVAL 28 DAYS
                           AND ts >= {t0} - INTERVAL 84 DAYS THEN 1 END) / 2 AS base28
        FROM po GROUP BY product_id
    ),
    top5 AS (  -- top 5% số đơn trong các món có bán, đã lên sàn đủ 12 tuần
        SELECT product_id, growth, percentile(growth, array(0.25, 0.75)) OVER () AS q
        FROM (
            SELECT c.product_id, (n28 + 1) / (base28 + 1) AS growth, first_ts,
                   n28 >= percentile(n28, 0.95) OVER () AS is_top5
            FROM cnt c JOIN prod USING (product_id) WHERE n28 > 0
        )
        WHERE is_top5 AND first_ts < {t0} - INTERVAL 84 DAYS
    ),
    cat_cnt AS (
        SELECT cat,
               COUNT(CASE WHEN ts >= {t0} - INTERVAL 56 DAYS THEN 1 END) AS n_now,
               COUNT(CASE WHEN ts < {t0} - INTERVAL 56 DAYS THEN 1 END) AS n_prev
        FROM co WHERE ts >= {t0} - INTERVAL 112 DAYS GROUP BY cat
    ),
    cat_growth AS (  -- thị phần 8 tuần gần nhất so với 8 tuần trước, nửa số ngành nhiều đơn hơn
        SELECT cat, ratio, percentile(ratio, array(0.25, 0.75)) OVER () AS q
        FROM (
            SELECT cat, n_prev, n_now + n_prev >= percentile(n_now + n_prev, 0.5) OVER () AS is_big,
                   (n_now / NULLIF(SUM(n_now) OVER (), 0))
                       / NULLIF(n_prev / NULLIF(SUM(n_prev) OVER (), 0), 0) AS ratio
            FROM cat_cnt
        )
        WHERE is_big AND ratio IS NOT NULL AND cat IS NOT NULL
    ),
    season AS (
        SELECT cat, concat_ws(',', sort_array(collect_list(event))) AS events
        FROM (
            SELECT event, cat, x1, x1 / NULLIF(SUM(x1) OVER (PARTITION BY event), 0) AS s1,
                   x0 / NULLIF(SUM(x0) OVER (PARTITION BY event), 0) AS s0
            FROM (
                SELECT e.event, co.cat,
                       COUNT(CASE WHEN ts >= e.d1 AND ts < e.d2 THEN 1 END) AS x1,
                       COUNT(CASE WHEN ts < e.d1 OR ts >= e.d2 + INTERVAL 8 DAYS THEN 1 END) AS x0
                FROM ({events}) e
                JOIN co ON co.ts >= e.d1 - INTERVAL 28 DAYS AND co.ts < e.d2 + INTERVAL 36 DAYS
                WHERE e.d2 + INTERVAL 36 DAYS <= {t0}
                GROUP BY e.event, co.cat
            )
        )
        WHERE x1 >= 100 AND s1 >= 1.5 * s0 AND cat IS NOT NULL
        GROUP BY cat
    ),
    early AS (  -- 10 đánh giá đầu của đơn 1 món, giao đúng hẹn
        SELECT product_id, CAST(SUM(is_bad) AS INT) AS n_bad
        FROM (
            SELECT i.product_id, r.is_bad,
                   ROW_NUMBER() OVER (
                       PARTITION BY i.product_id ORDER BY o.order_purchase_ts, o.order_id) AS k
            FROM g_orders o
            JOIN g_reviews r USING (order_id)
            JOIN g_items i USING (order_id)
            WHERE o.item_count = 1 AND NOT o.is_late
        )
        WHERE k <= 10 GROUP BY product_id
    )
    SELECT product_id, c.n28 AS product_recent_orders,
           CASE WHEN t.growth >= t.q[1] THEN 'dang_bung'
                WHEN t.growth <= t.q[0] THEN 'cham_lai'
                WHEN t.growth IS NOT NULL THEN 'ban_deu' END AS product_growth,
           CASE WHEN g.ratio >= g.q[1] THEN 'tang'
                WHEN g.ratio <= g.q[0] THEN 'giam'
                WHEN g.ratio IS NOT NULL THEN 'on_dinh' END AS category_growth,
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
    bad AS (  -- chỉ đơn một người bán, để biết chắc khách chê ai
        SELECT i.seller_id, AVG(r.is_bad) AS bad_rate
        FROM g_orders o
        JOIN g_reviews r USING (order_id)
        JOIN (SELECT DISTINCT order_id, seller_id FROM g_items) i USING (order_id)
        WHERE o.distinct_seller_count = 1
        GROUP BY i.seller_id HAVING COUNT(*) >= 10
    )
    SELECT seller_id,
           CASE WHEN c.base30 >= 5 THEN CAST(1 - c.n30 / c.base30 AS DECIMAL(8, 4)) END
               AS seller_order_drop,
           c.d30 AS seller_first_30d_orders,
           CAST(b.bad_rate AS DECIMAL(5, 4)) AS seller_prior_bad_rate,
           CAST(FLOOR((unix_timestamp({t0}) - 1 - unix_timestamp(c.first_ts)) / 86400) AS INT)
               AS seller_age_days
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
        f"SELECT '{name}' AS event, TIMESTAMP '{start}' AS d1, TIMESTAMP '{end}' AS d2"
        for name, start, end in SEASON_EVENTS
    )
    params = {
        "t0": f"(TIMESTAMP '{cutoff}' + INTERVAL 1 DAY)",
        "window_start": WINDOW_START,
        "events": events,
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

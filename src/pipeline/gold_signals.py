"""BẢN NHÁP, CHƯA DÙNG: Gold layer & M3 DQ checks (không được gọi trong `run_all.py`).

Đọc theo kiến trúc cũ (bảng Postgres `silver.*`, `raw.*`) và chỉ có 10 signal; định nghĩa
chính thức xem `docs/m2/plan_m2.md`. Sẽ được viết lại ở M2 sau khi Silver trên MinIO được merge.

LƯU Ý CHO NHÓM:
- File này là khung tham khảo cho giai đoạn M2/M3 (tính 10 Customer Signals theo `as_of_date` + kiểm tra DQ).
- Khi triển khai M2/M3 theo kiến trúc MinIO + PostgreSQL (Gold only), hãy cập nhật nguồn đọc sang
  `spark.read.parquet(cfg.lake_uri("silver", ...))`, thêm migration `yoyo` tạo bảng `gold.customer_signals`
  và `dq.*`, rồi nạp kết quả Gold + DQ vào PostgreSQL. Có thể điều chỉnh lại công thức signal nếu nhóm thống nhất thay đổi.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from src.common.config import Settings, get_settings
from src.common.db import get_connection, log_dq_check
from src.common.spark_pg import read_pg, write_pg


def run_gold_and_dq(
    spark: SparkSession,
    run_id: str,
    as_of_date: str | None = None,
    settings: Settings | None = None,
) -> dict[str, object]:
    cfg = settings or get_settings()
    cutoff = as_of_date or cfg.as_of_date

    read_pg(spark, "silver.clean_orders", settings=cfg).createOrReplaceTempView("clean_orders")
    read_pg(spark, "silver.clean_products", settings=cfg).createOrReplaceTempView("clean_products")
    read_pg(spark, "raw.order_items", settings=cfg).createOrReplaceTempView("raw_order_items")

    signals_df = spark.sql(
        f"""
        WITH base_cust AS (
            SELECT
                customer_unique_id,
                max_by(customer_state, order_purchase_ts) AS customer_state,
                max_by(customer_city, order_purchase_ts) AS customer_city,
                CAST(COUNT(*) AS INT) AS total_orders_all_statuses,
                CAST(SUM(CASE WHEN is_valid_delivered_as_of THEN 1 ELSE 0 END) AS INT) AS frequency_orders,
                CAST(SUM(CASE WHEN order_status IN ('canceled', 'unavailable') THEN 1 ELSE 0 END) AS INT) AS canceled_orders,
                MIN(order_purchase_ts) AS first_order_ts,
                MAX(CASE WHEN is_valid_delivered_as_of THEN order_purchase_ts END) AS last_delivered_order_ts,
                SUM(CASE WHEN is_valid_delivered_as_of THEN order_gross_value ELSE CAST(0.00 AS DECIMAL(12, 2)) END) AS monetary_total,
                AVG(CASE WHEN is_valid_delivered_as_of AND NOT has_review_before_purchase THEN order_review_score END) AS avg_review_score,
                SUM(CASE WHEN is_valid_delivered_as_of AND NOT has_timestamp_anomaly THEN 1 ELSE 0 END) AS valid_delivery_ts_orders,
                SUM(CASE WHEN is_valid_delivered_as_of AND NOT has_timestamp_anomaly AND order_delivered_ts > order_estimated_ts THEN 1 ELSE 0 END) AS late_delivered_orders
            FROM clean_orders
            GROUP BY customer_unique_id
        ),
        fav_cat AS (
            SELECT
                customer_unique_id,
                product_category_name_en AS favorite_category
            FROM (
                SELECT
                    co.customer_unique_id,
                    cp.product_category_name_en,
                    ROW_NUMBER() OVER (
                        PARTITION BY co.customer_unique_id
                        ORDER BY COUNT(*) DESC, SUM(oi.price) DESC, cp.product_category_name_en ASC
                    ) AS rn
                FROM clean_orders co
                JOIN raw_order_items oi ON co.order_id = oi.order_id
                LEFT JOIN clean_products cp ON oi.product_id = cp.product_id
                WHERE co.is_valid_delivered_as_of
                GROUP BY co.customer_unique_id, cp.product_category_name_en
            )
            WHERE rn = 1
        ),
        metrics AS (
            SELECT
                b.customer_unique_id,
                DATE '{cutoff}' AS as_of_date,
                b.customer_state,
                b.customer_city,
                CASE
                    WHEN b.last_delivered_order_ts IS NOT NULL
                    THEN CAST(datediff(DATE '{cutoff}', CAST(b.last_delivered_order_ts AS DATE)) AS INT)
                    ELSE NULL
                END AS recency_days,
                b.frequency_orders,
                CAST(ROUND(b.monetary_total, 2) AS DECIMAL(12, 2)) AS monetary_total,
                CASE
                    WHEN b.frequency_orders > 0
                    THEN CAST(ROUND(b.monetary_total / b.frequency_orders, 2) AS DECIMAL(12, 2))
                    ELSE NULL
                END AS avg_order_value,
                CAST(ROUND(b.avg_review_score, 2) AS DECIMAL(4, 2)) AS avg_review_score,
                CASE
                    WHEN b.valid_delivery_ts_orders > 0
                    THEN CAST(ROUND(b.late_delivered_orders * 1.0 / b.valid_delivery_ts_orders, 4) AS DECIMAL(5, 4))
                    ELSE NULL
                END AS late_delivery_rate,
                COALESCE(fc.favorite_category, 'no_delivered_orders') AS favorite_category,
                CAST(ROUND(b.canceled_orders * 1.0 / b.total_orders_all_statuses, 4) AS DECIMAL(5, 4)) AS cancel_rate,
                CAST(datediff(DATE '{cutoff}', CAST(b.first_order_ts AS DATE)) AS INT) AS customer_tenure_days,
                b.total_orders_all_statuses,
                (b.frequency_orders = 0) AS is_cold_start_no_delivered
            FROM base_cust b
            LEFT JOIN fav_cat fc ON b.customer_unique_id = fc.customer_unique_id
        ),
        rfm_thresholds AS (
            SELECT
                percentile(recency_days, 0.33) AS r_p33,
                percentile(recency_days, 0.67) AS r_p67,
                percentile(monetary_total, 0.67) AS m_p67
            FROM metrics
            WHERE frequency_orders > 0
        )
        SELECT
            m.customer_unique_id,
            m.as_of_date,
            m.customer_state,
            m.customer_city,
            m.recency_days,
            m.frequency_orders,
            m.monetary_total,
            m.avg_order_value,
            m.avg_review_score,
            m.late_delivery_rate,
            m.favorite_category,
            m.cancel_rate,
            m.customer_tenure_days,
            m.total_orders_all_statuses,
            m.is_cold_start_no_delivered,
            CASE
                WHEN m.frequency_orders = 0 THEN 'No_Completed_Order'
                WHEN m.frequency_orders >= 2 AND m.recency_days <= t.r_p33 AND m.monetary_total >= t.m_p67 THEN 'Champions'
                WHEN m.frequency_orders >= 2 THEN 'Loyal_Repeat'
                WHEN m.recency_days <= t.r_p33 AND m.monetary_total >= t.m_p67 THEN 'Recent_High_Value'
                WHEN m.recency_days <= t.r_p33 THEN 'Recent_Active'
                WHEN m.recency_days <= t.r_p67 THEN 'Needs_Attention'
                ELSE 'At_Risk_Hibernating'
            END AS rfm_segment
        FROM metrics m
        CROSS JOIN rfm_thresholds t
        """
    )

    signals_df.cache()
    total_customers = signals_df.count()

    # Replace only this as_of_date snapshot so historical snapshots can coexist
    with get_connection(cfg) as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM gold.customer_signals WHERE as_of_date = %s;", (cutoff,))
        conn.commit()

    write_pg(
        signals_df,
        "gold.customer_signals",
        mode="append",
        truncate=False,
        settings=cfg,
    )
    print(f"[Gold] gold.customer_signals (as_of={cutoff}): {total_customers:,} rows")

    # Automated DQ verification checks -> logged to dq.dq_check_results
    signals_df.createOrReplaceTempView("gold_signals")
    dq_row = spark.sql(
        """
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT customer_unique_id) AS unique_customers,
            SUM(CASE WHEN recency_days < 0 THEN 1 ELSE 0 END) AS neg_recency,
            SUM(CASE WHEN customer_tenure_days < 0 THEN 1 ELSE 0 END) AS neg_tenure,
            ROUND(SUM(monetary_total), 2) AS sig_rev
        FROM gold_signals
        """
    ).collect()[0]

    ord_rev_row = spark.sql(
        """
        SELECT ROUND(SUM(order_gross_value), 2) AS ord_rev
        FROM clean_orders
        WHERE is_valid_delivered_as_of
        """
    ).collect()[0]

    dup_count = int(dq_row["total_rows"] - dq_row["unique_customers"])
    neg_recency = int(dq_row["neg_recency"] or 0)
    neg_tenure = int(dq_row["neg_tenure"] or 0)
    sig_rev = float(dq_row["sig_rev"] or 0.0)
    ord_rev = float(ord_rev_row["ord_rev"] or 0.0)
    rev_diff = round(abs(sig_rev - ord_rev), 2)

    checks = [
        (
            "grain_uniqueness_customer_signals",
            "gold.customer_signals",
            "P0",
            dup_count == 0,
            dup_count,
            f"total={dq_row['total_rows']}, unique={dq_row['unique_customers']}",
        ),
        (
            "revenue_reconciliation_gold_vs_silver",
            "gold.customer_signals",
            "P0",
            rev_diff == 0.0,
            0 if rev_diff == 0.0 else 1,
            f"gold_monetary_sum={sig_rev:.2f}, silver_orders_sum={ord_rev:.2f}, diff={rev_diff:.2f}",
        ),
        (
            "no_future_leakage_recency_tenure",
            "gold.customer_signals",
            "P0",
            (neg_recency + neg_tenure) == 0,
            neg_recency + neg_tenure,
            f"negative_recency={neg_recency}, negative_tenure={neg_tenure}",
        ),
    ]

    for rule_name, target_table, severity, passed, failed_rows, details in checks:
        log_dq_check(
            run_id=run_id,
            rule_name=rule_name,
            target_table=target_table,
            severity=severity,
            passed=passed,
            failed_row_count=failed_rows,
            details=details,
            settings=cfg,
        )
        status_txt = "PASS" if passed else "FAIL"
        print(f"[DQ][{status_txt}] {rule_name}: {details}")

    signals_df.unpersist()
    return {
        "customers_count": total_customers,
        "signal_monetary_sum": sig_rev,
        "revenue_diff": rev_diff,
    }

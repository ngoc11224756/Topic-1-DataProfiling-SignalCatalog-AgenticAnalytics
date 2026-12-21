"""Build Clean Layer (with is_valid / data_caveat flags) and Customer Signal Table (M2).

Usage:
    python -m src.signals.build_signals [--as-of 2018-08-31]

Design principles:
- Strictly point-in-time (no future leakage): only events <= as_of_date are included.
  Delivery & review attributes only use timestamps <= as_of_date so future deliveries
  or future reviews never leak into historical snapshots.
- Keep + Flag instead of blind deletion: anomalous records carry is_valid / data_caveat
  flags so downstream DQ Suite (M3) and NL->SQL Agent (M4) can warn or refuse accurately.
- Cold-start safe: customers with 0 delivered orders (e.g., only canceled/pending orders)
  still appear in customer_signals with explicit default/NULL semantics and is_new_or_no_delivered = True.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import duckdb
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
SAMPLE_DIR = PROJECT_ROOT / "sample_data"

# Manual EN translations for the 2 untranslated categories found in M1 (ISS-08)
EXTRA_CATEGORY_TRANSLATIONS = {
    "pc_gamer": "pc_gamer",
    "portateis_cozinha_e_preparadores_de_alimentos": "portable_kitchen_and_food_preparers",
}


def build_clean_and_signals(
    raw_dir: Path = RAW_DIR,
    processed_dir: Path = PROCESSED_DIR,
    as_of_date: str = "2018-08-31",
    save_sample: bool = True,
) -> dict[str, object]:
    """Build DuckDB clean layer + customer_signals parquet/table and return verification stats."""
    processed_dir.mkdir(parents=True, exist_ok=True)
    db_path = processed_dir / "olist_analytics.duckdb"
    if db_path.exists():
        db_path.unlink()

    con = duckdb.connect(str(db_path))

    # 1. Load raw CSVs as views
    raw_tables = {
        "raw_customers": "olist_customers_dataset.csv",
        "raw_geolocation": "olist_geolocation_dataset.csv",
        "raw_order_items": "olist_order_items_dataset.csv",
        "raw_order_payments": "olist_order_payments_dataset.csv",
        "raw_order_reviews": "olist_order_reviews_dataset.csv",
        "raw_orders": "olist_orders_dataset.csv",
        "raw_products": "olist_products_dataset.csv",
        "raw_sellers": "olist_sellers_dataset.csv",
        "raw_category_translation": "product_category_name_translation.csv",
    }
    for tbl, fname in raw_tables.items():
        fpath = raw_dir / fname
        if not fpath.exists():
            raise FileNotFoundError(f"Missing raw file: {fpath}")
        con.execute(f"CREATE VIEW {tbl} AS SELECT * FROM read_csv_auto('{fpath.as_posix()}', header=true)")

    # 2. Clean Dimension: dim_geolocation (dedup + median lat/lng within Brazil bbox, ISS-03)
    con.execute("""
        CREATE TABLE clean_dim_geolocation AS
        SELECT
            geolocation_zip_code_prefix AS zip_code_prefix,
            MEDIAN(geolocation_lat) AS lat,
            MEDIAN(geolocation_lng) AS lng,
            ANY_VALUE(geolocation_city) AS city,
            ANY_VALUE(geolocation_state) AS state,
            COUNT(*) AS raw_coord_count
        FROM raw_geolocation
        WHERE geolocation_lat BETWEEN -34.0 AND 6.0
          AND geolocation_lng BETWEEN -74.0 AND -34.0
        GROUP BY geolocation_zip_code_prefix
    """)

    # 3. Clean Dimension: clean_products (fix column typos + complete EN category translation, ISS-08)
    extra_df = pd.DataFrame(
        list(EXTRA_CATEGORY_TRANSLATIONS.items()),
        columns=["product_category_name", "product_category_name_english"],
    )
    con.register("extra_cat_tr", extra_df)
    con.execute("""
        CREATE TABLE clean_products AS
        WITH full_tr AS (
            SELECT product_category_name, product_category_name_english FROM raw_category_translation
            UNION ALL
            SELECT product_category_name, product_category_name_english FROM extra_cat_tr
        )
        SELECT
            p.product_id,
            COALESCE(p.product_category_name, 'unknown') AS product_category_name_pt,
            COALESCE(t.product_category_name_english, p.product_category_name, 'unknown') AS product_category_name_en,
            p.product_name_lenght AS product_name_length,
            p.product_description_lenght AS product_description_length,
            p.product_photos_qty,
            p.product_weight_g,
            p.product_length_cm,
            p.product_height_cm,
            p.product_width_cm,
            CASE
                WHEN p.product_category_name IS NULL THEN 'missing_category'
                WHEN p.product_weight_g IS NULL OR p.product_weight_g <= 0 THEN 'invalid_weight'
                ELSE NULL
            END AS data_caveat
        FROM raw_products p
        LEFT JOIN full_tr t ON p.product_category_name = t.product_category_name
    """)

    # 4. Clean Orders with is_valid & data_caveat flags (ISS-02, ISS-04, ISS-06, ISS-09)
    con.execute(f"""
        CREATE TABLE clean_orders AS
        WITH items_agg AS (
            SELECT
                order_id,
                COUNT(*) AS item_count,
                SUM(price) AS items_price_total,
                SUM(freight_value) AS items_freight_total,
                SUM(price + freight_value) AS order_gross_value
            FROM raw_order_items
            GROUP BY order_id
        ),
        pay_agg AS (
            SELECT
                order_id,
                COUNT(*) AS payment_rows,
                SUM(payment_value) AS payment_total,
                BOOL_OR(payment_type = 'not_defined' OR payment_value <= 0 OR payment_installments <= 0) AS has_payment_anomaly
            FROM raw_order_payments
            GROUP BY order_id
        ),
        rev_agg AS (
            SELECT
                r.order_id,
                AVG(r.review_score) AS order_review_score,
                MAX(CAST(r.review_creation_date AS TIMESTAMP)) AS latest_review_creation_date,
                BOOL_OR(CAST(r.review_creation_date AS TIMESTAMP) < CAST(o.order_purchase_timestamp AS TIMESTAMP)) AS has_review_before_purchase
            FROM raw_order_reviews r
            JOIN raw_orders o ON r.order_id = o.order_id
            WHERE CAST(r.review_creation_date AS TIMESTAMP) <= TIMESTAMP '{as_of_date} 23:59:59'
            GROUP BY r.order_id
        )
        SELECT
            o.order_id,
            o.customer_id,
            c.customer_unique_id,
            c.customer_state,
            c.customer_city,
            o.order_status,
            CAST(o.order_purchase_timestamp AS TIMESTAMP) AS order_purchase_ts,
            CAST(o.order_approved_at AS TIMESTAMP) AS order_approved_ts,
            CAST(o.order_delivered_carrier_date AS TIMESTAMP) AS order_carrier_ts,
            CAST(o.order_delivered_customer_date AS TIMESTAMP) AS order_delivered_ts,
            CAST(o.order_estimated_delivery_date AS TIMESTAMP) AS order_estimated_ts,
            COALESCE(i.item_count, 0) AS item_count,
            COALESCE(i.items_price_total, 0.0) AS items_price_total,
            COALESCE(i.items_freight_total, 0.0) AS items_freight_total,
            COALESCE(i.order_gross_value, 0.0) AS order_gross_value,
            COALESCE(p.payment_total, 0.0) AS payment_total,
            r.order_review_score,
            r.latest_review_creation_date,
            -- Temporal & completeness flags
            (CAST(o.order_purchase_timestamp AS TIMESTAMP) BETWEEN TIMESTAMP '2017-01-01 00:00:00' AND TIMESTAMP '2018-08-31 23:59:59') AS is_complete_period,
            (
                (o.order_delivered_carrier_date IS NOT NULL AND CAST(o.order_delivered_carrier_date AS TIMESTAMP) < CAST(o.order_purchase_timestamp AS TIMESTAMP))
                OR (o.order_delivered_carrier_date IS NOT NULL AND o.order_approved_at IS NOT NULL AND CAST(o.order_delivered_carrier_date AS TIMESTAMP) < CAST(o.order_approved_at AS TIMESTAMP))
                OR (o.order_delivered_customer_date IS NOT NULL AND o.order_delivered_carrier_date IS NOT NULL AND CAST(o.order_delivered_customer_date AS TIMESTAMP) < CAST(o.order_delivered_carrier_date AS TIMESTAMP))
                OR (o.order_status = 'delivered' AND o.order_delivered_customer_date IS NULL)
                OR (o.order_status = 'canceled' AND o.order_delivered_customer_date IS NOT NULL)
            ) AS has_timestamp_anomaly,
            (i.order_id IS NOT NULL AND p.order_id IS NOT NULL AND ABS(p.payment_total - i.order_gross_value) > 1.0) AS has_payment_mismatch,
            COALESCE(p.has_payment_anomaly, FALSE) AS has_payment_anomaly,
            COALESCE(r.has_review_before_purchase, FALSE) AS has_review_before_purchase,
            -- Valid delivered order flag (strictly <= as_of_date to prevent future leakage)
            (
                o.order_status = 'delivered'
                AND i.order_id IS NOT NULL
                AND o.order_delivered_customer_date IS NOT NULL
                AND CAST(o.order_delivered_customer_date AS TIMESTAMP) <= TIMESTAMP '{as_of_date} 23:59:59'
            ) AS is_valid_delivered_as_of,
            -- Caveat summary string for Agent M4
            NULLIF(CONCAT_WS('; ',
                CASE WHEN NOT (CAST(o.order_purchase_timestamp AS TIMESTAMP) BETWEEN TIMESTAMP '2017-01-01 00:00:00' AND TIMESTAMP '2018-08-31 23:59:59') THEN 'boundary_sparse_period' END,
                CASE WHEN o.order_status = 'delivered' AND o.order_delivered_customer_date IS NULL THEN 'delivered_missing_date' END,
                CASE WHEN o.order_status = 'canceled' AND o.order_delivered_customer_date IS NOT NULL THEN 'canceled_has_delivered_date' END,
                CASE WHEN i.order_id IS NOT NULL AND p.order_id IS NOT NULL AND ABS(p.payment_total - i.order_gross_value) > 1.0 THEN 'payment_items_mismatch' END,
                CASE WHEN COALESCE(r.has_review_before_purchase, FALSE) THEN 'review_before_purchase' END
            ), '') AS data_caveat
        FROM raw_orders o
        LEFT JOIN raw_customers c ON o.customer_id = c.customer_id
        LEFT JOIN items_agg i ON o.order_id = i.order_id
        LEFT JOIN pay_agg p ON o.order_id = p.order_id
        LEFT JOIN rev_agg r ON o.order_id = r.order_id
        WHERE CAST(o.order_purchase_timestamp AS TIMESTAMP) <= TIMESTAMP '{as_of_date} 23:59:59'
    """)

    # 5. Build Customer Signal Table (10 Signals at customer_unique_id grain as of as_of_date)
    con.execute(f"""
        CREATE TABLE customer_signals AS
        WITH base_cust AS (
            SELECT
                customer_unique_id,
                ARG_MAX(customer_state, order_purchase_ts) AS customer_state,
                ARG_MAX(customer_city, order_purchase_ts) AS customer_city,
                COUNT(*) AS total_orders_all_statuses,
                SUM(CASE WHEN is_valid_delivered_as_of THEN 1 ELSE 0 END) AS frequency_orders,
                SUM(CASE WHEN order_status IN ('canceled', 'unavailable') THEN 1 ELSE 0 END) AS canceled_orders,
                MIN(order_purchase_ts) AS first_order_ts,
                MAX(CASE WHEN is_valid_delivered_as_of THEN order_purchase_ts END) AS last_delivered_order_ts,
                SUM(CASE WHEN is_valid_delivered_as_of THEN order_gross_value ELSE 0.0 END) AS monetary_total,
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
                    COUNT(*) AS item_cnt,
                    SUM(oi.price) AS cat_spend,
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
                DATE '{as_of_date}' AS as_of_date,
                b.customer_state,
                b.customer_city,
                -- Signal 1: recency_days (NULL if no delivered order yet -> cold-start safe)
                CASE
                    WHEN b.last_delivered_order_ts IS NOT NULL
                    THEN DATE_DIFF('day', CAST(b.last_delivered_order_ts AS DATE), DATE '{as_of_date}')
                    ELSE NULL
                END AS recency_days,
                -- Signal 2: frequency_orders
                b.frequency_orders,
                -- Signal 3: monetary_total (gross = price + freight of valid delivered orders <= as_of_date)
                ROUND(b.monetary_total, 2) AS monetary_total,
                -- Signal 4: avg_order_value (NULL if 0 delivered orders so AVG is not distorted)
                CASE
                    WHEN b.frequency_orders > 0 THEN ROUND(b.monetary_total / b.frequency_orders, 2)
                    ELSE NULL
                END AS avg_order_value,
                -- Signal 5: avg_review_score
                ROUND(b.avg_review_score, 2) AS avg_review_score,
                -- Signal 6: late_delivery_rate
                CASE
                    WHEN b.valid_delivery_ts_orders > 0 THEN ROUND(b.late_delivered_orders * 1.0 / b.valid_delivery_ts_orders, 4)
                    ELSE NULL
                END AS late_delivery_rate,
                -- Signal 7: favorite_category
                COALESCE(fc.favorite_category, 'no_delivered_orders') AS favorite_category,
                -- Signal 8: cancel_rate
                ROUND(b.canceled_orders * 1.0 / NULLIF(b.total_orders_all_statuses, 0), 4) AS cancel_rate,
                -- Signal 9: customer_tenure_days
                DATE_DIFF('day', CAST(b.first_order_ts AS DATE), DATE '{as_of_date}') AS customer_tenure_days,
                -- Helper flags
                b.total_orders_all_statuses,
                (b.frequency_orders = 0) AS is_cold_start_no_delivered
            FROM base_cust b
            LEFT JOIN fav_cat fc ON b.customer_unique_id = fc.customer_unique_id
        ),
        rfm_thresholds AS (
            SELECT
                QUANTILE_CONT(recency_days, 0.33) AS r_p33,
                QUANTILE_CONT(recency_days, 0.67) AS r_p67,
                QUANTILE_CONT(monetary_total, 0.67) AS m_p67
            FROM metrics
            WHERE frequency_orders > 0
        )
        SELECT
            m.*,
            -- Signal 10: rfm_segment (transparent rule-based segmentation)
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
    """)

    # Export Parquet files for fast downstream usage
    con.execute(f"COPY clean_orders TO '{(processed_dir / 'clean_orders.parquet').as_posix()}' (FORMAT PARQUET)")
    con.execute(f"COPY customer_signals TO '{(processed_dir / 'customer_signals.parquet').as_posix()}' (FORMAT PARQUET)")

    if save_sample:
        SAMPLE_DIR.mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY (SELECT * FROM customer_signals LIMIT 20) TO '{(SAMPLE_DIR / 'sample_customer_signals.csv').as_posix()}' (HEADER, DELIMITER ',')")

    # Verification checks (No Leakage, Cold-Start, Join Grain Reconciliation)
    stats = {}
    stats["as_of_date"] = as_of_date
    stats["total_customers"] = con.execute("SELECT COUNT(*) FROM customer_signals").fetchone()[0]
    stats["unique_customers"] = con.execute("SELECT COUNT(DISTINCT customer_unique_id) FROM customer_signals").fetchone()[0]
    stats["cold_start_customers"] = con.execute("SELECT COUNT(*) FROM customer_signals WHERE is_cold_start_no_delivered").fetchone()[0]

    # Grain reconciliation: sum(monetary_total) across customers == sum(order_gross_value) across valid delivered orders
    sig_rev = con.execute("SELECT ROUND(SUM(monetary_total), 2) FROM customer_signals").fetchone()[0]
    ord_rev = con.execute("SELECT ROUND(SUM(order_gross_value), 2) FROM clean_orders WHERE is_valid_delivered_as_of").fetchone()[0]
    stats["signal_monetary_sum"] = sig_rev
    stats["orders_gross_sum"] = ord_rev
    stats["revenue_diff"] = round(abs(sig_rev - ord_rev), 2)

    # Leakage check: any negative recency_days or tenure_days?
    stats["negative_recency_count"] = con.execute("SELECT COUNT(*) FROM customer_signals WHERE recency_days < 0").fetchone()[0]
    stats["negative_tenure_count"] = con.execute("SELECT COUNT(*) FROM customer_signals WHERE customer_tenure_days < 0").fetchone()[0]

    # Segment breakdown
    seg_df = con.execute("""
        SELECT
            rfm_segment,
            COUNT(*) AS customers,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_customers,
            ROUND(AVG(monetary_total), 2) AS avg_monetary,
            ROUND(AVG(avg_order_value), 2) AS avg_aov,
            ROUND(AVG(recency_days), 1) AS avg_recency
        FROM customer_signals
        GROUP BY rfm_segment
        ORDER BY customers DESC
    """).fetchdf()
    stats["segment_summary"] = seg_df

    con.close()
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Build Olist Clean Layer & Customer Signal Table.")
    parser.add_argument("--as-of", default="2018-08-31", help="Point-in-time snapshot date (YYYY-MM-DD).")
    args = parser.parse_args()

    stats = build_clean_and_signals(as_of_date=args.as_of)
    print(f"=== M2 Signal Build Verification (as_of={stats['as_of_date']}) ===")
    print(f"Total customers in customer_signals : {stats['total_customers']:,} (unique: {stats['unique_customers']:,})")
    print(f"Cold-start (0 delivered orders)     : {stats['cold_start_customers']:,}")
    print(f"Signal monetary sum                 : {stats['signal_monetary_sum']:,.2f} BRL")
    print(f"Clean orders gross sum (valid deliv): {stats['orders_gross_sum']:,.2f} BRL")
    print(f"Grain reconciliation diff           : {stats['revenue_diff']:.2f} BRL")
    print(f"Leakage check (recency < 0)         : {stats['negative_recency_count']}")
    print(f"Leakage check (tenure < 0)          : {stats['negative_tenure_count']}")
    print("\nRFM Segment Breakdown:")
    print(stats["segment_summary"].to_string(index=False))


if __name__ == "__main__":
    main()

"""Silver layer transforms (M2 starter template — chưa chạy mặc định trong `run_all.py`).

LƯU Ý CHO NHÓM:
- File này là khung tham khảo cho giai đoạn M2 (ép kiểu, làm sạch, gắn cờ `is_valid` / `data_caveat`).
- Hiện đang đọc/ghi theo mẫu bảng Postgres cũ; khi triển khai M2 theo kiến trúc MinIO,
  hãy sửa nguồn đọc sang `spark.read.parquet(cfg.lake_uri("bronze", tbl))`
  và ghi đầu ra lên `cfg.lake_uri("silver", ...)` (có thể chỉnh sửa lại logic theo kết quả EDA M1).
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from src.common.config import Settings, get_settings
from src.common.spark_pg import read_pg, write_pg

EXTRA_CATEGORY_TRANSLATIONS = [
    ("pc_gamer", "pc_gamer"),
    ("portateis_cozinha_e_preparadores_de_alimentos", "portable_kitchen_and_food_preparers"),
]


def run_silver(
    spark: SparkSession,
    as_of_date: str | None = None,
    settings: Settings | None = None,
) -> dict[str, int]:
    cfg = settings or get_settings()
    cutoff = as_of_date or cfg.as_of_date

    # Register raw tables from PostgreSQL as Spark temp views
    for tbl in (
        "orders",
        "customers",
        "order_items",
        "order_payments",
        "order_reviews",
        "products",
        "geolocation",
        "product_category_name_translation",
    ):
        read_pg(spark, f"raw.{tbl}", settings=cfg).createOrReplaceTempView(f"raw_{tbl}")

    extra_tr_df = spark.createDataFrame(
        EXTRA_CATEGORY_TRANSLATIONS,
        ["product_category_name", "product_category_name_english"],
    )
    extra_tr_df.createOrReplaceTempView("extra_cat_tr")

    # 1. silver.clean_dim_geolocation (dedup + median lat/lng within Brazil bbox)
    geo_df = spark.sql(
        """
        SELECT
            geolocation_zip_code_prefix AS zip_code_prefix,
            percentile_approx(geolocation_lat, 0.5) AS lat,
            percentile_approx(geolocation_lng, 0.5) AS lng,
            first(geolocation_city, true) AS city,
            first(geolocation_state, true) AS state,
            COUNT(*) AS raw_coord_count
        FROM raw_geolocation
        WHERE geolocation_lat BETWEEN -34.0 AND 6.0
          AND geolocation_lng BETWEEN -74.0 AND -34.0
        GROUP BY geolocation_zip_code_prefix
        """
    )
    geo_count = geo_df.count()
    write_pg(geo_df, "silver.clean_dim_geolocation", settings=cfg)
    print(f"[Silver] silver.clean_dim_geolocation: {geo_count:,} rows")

    # 2. silver.clean_products (fix column typos + complete EN category translation)
    products_df = spark.sql(
        """
        WITH full_tr AS (
            SELECT product_category_name, product_category_name_english
            FROM raw_product_category_name_translation
            UNION ALL
            SELECT product_category_name, product_category_name_english
            FROM extra_cat_tr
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
        """
    )
    prod_count = products_df.count()
    write_pg(products_df, "silver.clean_products", settings=cfg)
    print(f"[Silver] silver.clean_products: {prod_count:,} rows")

    # 3. silver.clean_orders (pre-aggregated items/payments/reviews + Keep & Flag)
    orders_df = spark.sql(
        f"""
        WITH items_agg AS (
            SELECT
                order_id,
                CAST(COUNT(*) AS INT) AS item_count,
                CAST(ROUND(SUM(price), 2) AS DECIMAL(12, 2)) AS items_price_total,
                CAST(ROUND(SUM(freight_value), 2) AS DECIMAL(12, 2)) AS items_freight_total,
                CAST(ROUND(SUM(price + freight_value), 2) AS DECIMAL(12, 2)) AS order_gross_value
            FROM raw_order_items
            GROUP BY order_id
        ),
        pay_agg AS (
            SELECT
                order_id,
                CAST(ROUND(SUM(payment_value), 2) AS DECIMAL(12, 2)) AS payment_total,
                BOOL_OR(
                    payment_type = 'not_defined'
                    OR payment_value <= 0
                    OR payment_installments <= 0
                ) AS has_payment_anomaly
            FROM raw_order_payments
            GROUP BY order_id
        ),
        rev_agg AS (
            SELECT
                r.order_id,
                CAST(ROUND(AVG(r.review_score), 2) AS DECIMAL(4, 2)) AS order_review_score,
                MAX(r.review_creation_date) AS latest_review_creation_date,
                BOOL_OR(r.review_creation_date < o.order_purchase_timestamp) AS has_review_before_purchase
            FROM raw_order_reviews r
            JOIN raw_orders o ON r.order_id = o.order_id
            WHERE r.review_creation_date <= TIMESTAMP '{cutoff} 23:59:59'
            GROUP BY r.order_id
        )
        SELECT
            o.order_id,
            o.customer_id,
            c.customer_unique_id,
            c.customer_state,
            c.customer_city,
            o.order_status,
            o.order_purchase_timestamp AS order_purchase_ts,
            o.order_approved_at AS order_approved_ts,
            o.order_delivered_carrier_date AS order_carrier_ts,
            o.order_delivered_customer_date AS order_delivered_ts,
            o.order_estimated_delivery_date AS order_estimated_ts,
            COALESCE(i.item_count, 0) AS item_count,
            COALESCE(i.items_price_total, CAST(0.00 AS DECIMAL(12, 2))) AS items_price_total,
            COALESCE(i.items_freight_total, CAST(0.00 AS DECIMAL(12, 2))) AS items_freight_total,
            COALESCE(i.order_gross_value, CAST(0.00 AS DECIMAL(12, 2))) AS order_gross_value,
            COALESCE(p.payment_total, CAST(0.00 AS DECIMAL(12, 2))) AS payment_total,
            r.order_review_score,
            r.latest_review_creation_date,
            (
                o.order_purchase_timestamp BETWEEN TIMESTAMP '2017-01-01 00:00:00'
                                               AND TIMESTAMP '2018-08-31 23:59:59'
            ) AS is_complete_period,
            (
                (o.order_delivered_carrier_date IS NOT NULL AND o.order_delivered_carrier_date < o.order_purchase_timestamp)
                OR (o.order_delivered_carrier_date IS NOT NULL AND o.order_approved_at IS NOT NULL AND o.order_delivered_carrier_date < o.order_approved_at)
                OR (o.order_delivered_customer_date IS NOT NULL AND o.order_delivered_carrier_date IS NOT NULL AND o.order_delivered_customer_date < o.order_delivered_carrier_date)
                OR (o.order_status = 'delivered' AND o.order_delivered_customer_date IS NULL)
                OR (o.order_status = 'canceled' AND o.order_delivered_customer_date IS NOT NULL)
            ) AS has_timestamp_anomaly,
            (
                i.order_id IS NOT NULL
                AND p.order_id IS NOT NULL
                AND ABS(p.payment_total - i.order_gross_value) > 1.0
            ) AS has_payment_mismatch,
            COALESCE(p.has_payment_anomaly, FALSE) AS has_payment_anomaly,
            COALESCE(r.has_review_before_purchase, FALSE) AS has_review_before_purchase,
            (
                o.order_status = 'delivered'
                AND i.order_id IS NOT NULL
                AND o.order_delivered_customer_date IS NOT NULL
                AND o.order_delivered_customer_date <= TIMESTAMP '{cutoff} 23:59:59'
            ) AS is_valid_delivered_as_of,
            NULLIF(
                CONCAT_WS(
                    '; ',
                    CASE WHEN NOT (o.order_purchase_timestamp BETWEEN TIMESTAMP '2017-01-01 00:00:00' AND TIMESTAMP '2018-08-31 23:59:59') THEN 'boundary_sparse_period' END,
                    CASE WHEN o.order_status = 'delivered' AND o.order_delivered_customer_date IS NULL THEN 'delivered_missing_date' END,
                    CASE WHEN o.order_status = 'canceled' AND o.order_delivered_customer_date IS NOT NULL THEN 'canceled_has_delivered_date' END,
                    CASE WHEN i.order_id IS NOT NULL AND p.order_id IS NOT NULL AND ABS(p.payment_total - i.order_gross_value) > 1.0 THEN 'payment_items_mismatch' END,
                    CASE WHEN COALESCE(r.has_review_before_purchase, FALSE) THEN 'review_before_purchase' END
                ),
                ''
            ) AS data_caveat
        FROM raw_orders o
        LEFT JOIN raw_customers c ON o.customer_id = c.customer_id
        LEFT JOIN items_agg i ON o.order_id = i.order_id
        LEFT JOIN pay_agg p ON o.order_id = p.order_id
        LEFT JOIN rev_agg r ON o.order_id = r.order_id
        WHERE o.order_purchase_timestamp <= TIMESTAMP '{cutoff} 23:59:59'
        """
    )
    orders_count = orders_df.count()
    write_pg(orders_df, "silver.clean_orders", settings=cfg)
    print(f"[Silver] silver.clean_orders: {orders_count:,} rows")

    return {
        "clean_dim_geolocation": geo_count,
        "clean_products": prod_count,
        "clean_orders": orders_count,
    }

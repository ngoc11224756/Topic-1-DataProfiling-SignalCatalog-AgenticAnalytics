-- Raw (Bronze) tables mirroring the 9 Olist CSVs.
-- depends: 001_init_schemas
-- Zip code prefixes are stored as VARCHAR to preserve leading zeros.

CREATE TABLE IF NOT EXISTS raw.orders (
    order_id                        VARCHAR(32),
    customer_id                     VARCHAR(32),
    order_status                    VARCHAR(32),
    order_purchase_timestamp        TIMESTAMP,
    order_approved_at               TIMESTAMP,
    order_delivered_carrier_date    TIMESTAMP,
    order_delivered_customer_date   TIMESTAMP,
    order_estimated_delivery_date   TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id                     VARCHAR(32),
    customer_unique_id              VARCHAR(32),
    customer_zip_code_prefix        VARCHAR(10),
    customer_city                   VARCHAR(128),
    customer_state                  VARCHAR(8)
);

CREATE TABLE IF NOT EXISTS raw.order_items (
    order_id                        VARCHAR(32),
    order_item_id                   INTEGER,
    product_id                      VARCHAR(32),
    seller_id                       VARCHAR(32),
    shipping_limit_date             TIMESTAMP,
    price                           DOUBLE PRECISION,
    freight_value                   DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS raw.order_payments (
    order_id                        VARCHAR(32),
    payment_sequential              INTEGER,
    payment_type                    VARCHAR(32),
    payment_installments            INTEGER,
    payment_value                   DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS raw.order_reviews (
    review_id                       VARCHAR(32),
    order_id                        VARCHAR(32),
    review_score                    INTEGER,
    review_comment_title            TEXT,
    review_comment_message          TEXT,
    review_creation_date            TIMESTAMP,
    review_answer_timestamp         TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.products (
    product_id                      VARCHAR(32),
    product_category_name           VARCHAR(128),
    product_name_lenght             INTEGER,
    product_description_lenght      INTEGER,
    product_photos_qty              INTEGER,
    product_weight_g                INTEGER,
    product_length_cm               INTEGER,
    product_height_cm               INTEGER,
    product_width_cm                INTEGER
);

CREATE TABLE IF NOT EXISTS raw.sellers (
    seller_id                       VARCHAR(32),
    seller_zip_code_prefix          VARCHAR(10),
    seller_city                     VARCHAR(128),
    seller_state                    VARCHAR(8)
);

CREATE TABLE IF NOT EXISTS raw.geolocation (
    geolocation_zip_code_prefix     VARCHAR(10),
    geolocation_lat                 DOUBLE PRECISION,
    geolocation_lng                 DOUBLE PRECISION,
    geolocation_city                VARCHAR(128),
    geolocation_state               VARCHAR(8)
);

CREATE TABLE IF NOT EXISTS raw.product_category_name_translation (
    product_category_name           VARCHAR(128),
    product_category_name_english   VARCHAR(128)
);

GRANT SELECT ON ALL TABLES IN SCHEMA raw TO agent_reader;

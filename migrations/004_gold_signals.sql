-- Create `staging` schema (internal JDBC landing, no `agent_reader` grants) and
-- 4 snapshot-partitioned Gold signal tables (`as_of_date` composite primary keys).
-- Matches `GOLD_TABLE_COLUMNS` in `src/pipeline/gold_signals.py`.

CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS gold.customer_signals (
    as_of_date DATE NOT NULL,
    customer_unique_id TEXT NOT NULL,
    monetary_total NUMERIC(12, 2) NOT NULL CHECK (monetary_total >= 0),
    customer_sector TEXT NOT NULL CHECK (
        customer_sector IN (
            'home_appliances',
            'home_furniture',
            'electronics_tech',
            'health_beauty',
            'fashion_accessories',
            'sports_leisure',
            'toys_baby_gifts',
            'garden_construction_tools',
            'auto',
            'books_stationery_media',
            'pet_shop',
            'food_drinks',
            'other',
            'unknown'
        )
    ),
    installment_preference TEXT NOT NULL CHECK (
        installment_preference IN ('cc_6plus', 'cc_2_5x', 'cc_1x', 'boleto', 'other')
    ),
    customer_status TEXT NOT NULL CHECK (
        customer_status IN ('needs_care', 'wait', 'ready_to_reoffer', 'dormant')
    ),
    last_monthly_payment NUMERIC(12, 2) CHECK (
        last_monthly_payment IS NULL OR last_monthly_payment >= 0
    ),
    days_since_delivery INTEGER CHECK (
        days_since_delivery IS NULL OR days_since_delivery >= 0
    ),
    last_installments INTEGER CHECK (
        last_installments IS NULL OR last_installments >= 1
    ),
    PRIMARY KEY (as_of_date, customer_unique_id)
);

CREATE TABLE IF NOT EXISTS gold.order_signals (
    as_of_date DATE NOT NULL,
    order_id TEXT NOT NULL,
    basket_type TEXT NOT NULL CHECK (
        basket_type IN ('1_item', 'multi_item_same_seller', 'multi_seller')
    ),
    region_late_risk TEXT CHECK (
        region_late_risk IS NULL OR region_late_risk IN ('high_risk', 'low_risk')
    ),
    days_to_promise_at_handover INTEGER,
    region_late_rate_prior NUMERIC(5, 4) CHECK (
        region_late_rate_prior IS NULL
        OR (region_late_rate_prior >= 0 AND region_late_rate_prior <= 1)
    ),
    customer_unique_id TEXT NOT NULL,
    customer_state TEXT,
    order_purchase_ts TIMESTAMP NOT NULL,
    delivery_state TEXT NOT NULL CHECK (
        delivery_state IN ('delivered', 'in_transit', 'awaiting_handover')
    ),
    days_since_delivery INTEGER CHECK (
        days_since_delivery IS NULL OR days_since_delivery >= 0
    ),
    PRIMARY KEY (as_of_date, order_id)
);

CREATE TABLE IF NOT EXISTS gold.product_signals (
    as_of_date DATE NOT NULL,
    product_id TEXT NOT NULL,
    product_recent_orders INTEGER NOT NULL CHECK (product_recent_orders >= 0),
    product_growth TEXT CHECK (
        product_growth IS NULL OR product_growth IN ('surging', 'steady', 'cooling')
    ),
    category_growth TEXT CHECK (
        category_growth IS NULL OR category_growth IN ('growing', 'stable', 'declining')
    ),
    category_season TEXT,
    product_early_bad_reviews INTEGER CHECK (
        product_early_bad_reviews IS NULL
        OR (product_early_bad_reviews >= 0 AND product_early_bad_reviews <= 10)
    ),
    category TEXT NOT NULL,
    sector TEXT NOT NULL CHECK (
        sector IN (
            'home_appliances',
            'home_furniture',
            'electronics_tech',
            'health_beauty',
            'fashion_accessories',
            'sports_leisure',
            'toys_baby_gifts',
            'garden_construction_tools',
            'auto',
            'books_stationery_media',
            'pet_shop',
            'food_drinks',
            'other',
            'unknown'
        )
    ),
    median_price NUMERIC(12, 2) NOT NULL CHECK (median_price >= 0),
    main_seller_id TEXT NOT NULL,
    PRIMARY KEY (as_of_date, product_id)
);

CREATE TABLE IF NOT EXISTS gold.seller_signals (
    as_of_date DATE NOT NULL,
    seller_id TEXT NOT NULL,
    seller_order_drop NUMERIC(8, 4) CHECK (
        seller_order_drop IS NULL OR seller_order_drop <= 1
    ),
    seller_first_30d_orders INTEGER NOT NULL CHECK (seller_first_30d_orders >= 1),
    seller_prior_bad_rate NUMERIC(5, 4) CHECK (
        seller_prior_bad_rate IS NULL
        OR (seller_prior_bad_rate >= 0 AND seller_prior_bad_rate <= 1)
    ),
    seller_age_days INTEGER NOT NULL CHECK (seller_age_days >= 0),
    is_first_order_left_censored BOOLEAN NOT NULL,
    orders_30d INTEGER NOT NULL CHECK (orders_30d >= 0),
    PRIMARY KEY (as_of_date, seller_id)
);

CREATE INDEX IF NOT EXISTS idx_customer_signals_status
    ON gold.customer_signals (as_of_date, customer_status);

CREATE INDEX IF NOT EXISTS idx_customer_signals_sector
    ON gold.customer_signals (as_of_date, customer_sector);

CREATE INDEX IF NOT EXISTS idx_order_signals_customer
    ON gold.order_signals (as_of_date, customer_unique_id);

CREATE INDEX IF NOT EXISTS idx_order_signals_delivery_state
    ON gold.order_signals (as_of_date, delivery_state);

CREATE INDEX IF NOT EXISTS idx_order_signals_state
    ON gold.order_signals (as_of_date, customer_state);

CREATE INDEX IF NOT EXISTS idx_product_signals_sector
    ON gold.product_signals (as_of_date, sector);

CREATE INDEX IF NOT EXISTS idx_product_signals_category
    ON gold.product_signals (as_of_date, category);

CREATE INDEX IF NOT EXISTS idx_product_signals_main_seller
    ON gold.product_signals (as_of_date, main_seller_id);

CREATE INDEX IF NOT EXISTS idx_seller_signals_drop
    ON gold.seller_signals (as_of_date, seller_order_drop);

CREATE INDEX IF NOT EXISTS idx_seller_signals_bad_rate
    ON gold.seller_signals (as_of_date, seller_prior_bad_rate);

GRANT SELECT ON gold.customer_signals, gold.order_signals, gold.product_signals, gold.seller_signals TO agent_reader;

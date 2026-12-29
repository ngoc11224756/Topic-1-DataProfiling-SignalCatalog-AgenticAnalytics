-- Combined Gold action/alert views, PostgreSQL COMMENT ON metadata, and agent_reader grants.
-- All views default to the latest as_of_date snapshot of their primary Gold table and join
-- secondary tables on the matching as_of_date so historical snapshots never bleed across dates.
-- Plain yoyo-compatible SQL: no semicolons inside quoted string literals.

-- 1. Customer actions: "Lien he luc nao, moi mon gi, ghi gia ra sao"
CREATE OR REPLACE VIEW gold.v_customer_actions AS
WITH eligible_products AS (
    SELECT
        p.sector,
        p.product_id,
        p.category,
        p.median_price,
        p.product_recent_orders,
        p.product_early_bad_reviews
    FROM gold.product_signals AS p
    LEFT JOIN gold.seller_signals AS s
        ON s.as_of_date = p.as_of_date
       AND s.seller_id = p.main_seller_id
    WHERE p.as_of_date = (SELECT MAX(as_of_date) FROM gold.customer_signals)
      AND p.sector NOT IN ('unknown', 'other')
      AND p.product_recent_orders >= 5
      AND (p.product_early_bad_reviews IS NULL OR p.product_early_bad_reviews < 3)
      AND (p.category_growth IS NULL OR p.category_growth <> 'declining')
      AND (s.seller_prior_bad_rate IS NULL OR s.seller_prior_bad_rate < 0.20)
),
top_product_per_sector AS (
    SELECT
        ranked.sector,
        ranked.product_id,
        ranked.category,
        ranked.median_price
    FROM (
        SELECT
            ep.sector,
            ep.product_id,
            ep.category,
            ep.median_price,
            ROW_NUMBER() OVER (
                PARTITION BY ep.sector
                ORDER BY
                    ep.product_recent_orders DESC,
                    COALESCE(ep.product_early_bad_reviews, 0) ASC,
                    ep.median_price ASC,
                    ep.product_id ASC
            ) AS rn
        FROM eligible_products AS ep
    ) AS ranked
    WHERE ranked.rn = 1
)
SELECT
    c.as_of_date,
    c.customer_unique_id,
    c.monetary_total,
    c.customer_sector,
    c.installment_preference,
    c.customer_status,
    c.days_since_delivery,
    c.last_monthly_payment,
    c.last_installments,
    CASE c.customer_status
        WHEN 'needs_care' THEN 'care_contact'
        WHEN 'ready_to_reoffer' THEN 'reoffer'
        WHEN 'wait' THEN 'hold'
        ELSE 'low_priority'
    END AS action,
    tp.product_id AS suggested_product_id,
    tp.category AS suggested_category,
    tp.median_price AS suggested_price,
    CASE
        WHEN c.installment_preference IN ('cc_6plus', 'cc_2_5x')
             AND c.last_installments >= 2
            THEN 'monthly_installment'
        ELSE 'full_price'
    END AS price_display_mode,
    CASE
        WHEN tp.median_price IS NOT NULL
             AND c.installment_preference IN ('cc_6plus', 'cc_2_5x')
             AND c.last_installments >= 2
            THEN ROUND(tp.median_price / c.last_installments, 2)
    END AS suggested_monthly_price,
    (tp.product_id IS NOT NULL) AS has_recommendation
FROM gold.customer_signals AS c
LEFT JOIN top_product_per_sector AS tp
    ON c.customer_status = 'ready_to_reoffer'
   AND c.customer_sector NOT IN ('unknown', 'other')
   AND tp.sector = c.customer_sector
WHERE c.as_of_date = (SELECT MAX(as_of_date) FROM gold.customer_signals);

-- 2. Order alerts: "Don nao de tre hoac giao thieu"
CREATE OR REPLACE VIEW gold.v_order_alerts AS
WITH flagged AS (
    SELECT
        o.as_of_date,
        o.order_id,
        o.customer_unique_id,
        o.customer_state,
        o.order_purchase_ts,
        o.delivery_state,
        o.days_since_delivery,
        o.basket_type,
        o.region_late_risk,
        o.region_late_rate_prior,
        o.days_to_promise_at_handover,
        (
            o.delivery_state <> 'delivered'
            AND o.days_to_promise_at_handover IS NOT NULL
            AND o.days_to_promise_at_handover <= 3
        ) AS alert_near_promise,
        COALESCE(
            o.delivery_state <> 'delivered'
            AND o.region_late_risk = 'high_risk',
            FALSE
        ) AS alert_high_risk_region,
        (o.basket_type = 'multi_seller') AS alert_multi_seller
    FROM gold.order_signals AS o
    WHERE o.as_of_date = (SELECT MAX(as_of_date) FROM gold.order_signals)
      AND (
          o.delivery_state <> 'delivered'
          OR (
              o.basket_type = 'multi_seller'
              AND o.delivery_state = 'delivered'
              AND o.days_since_delivery BETWEEN 0 AND 7
          )
      )
)
SELECT
    f.as_of_date,
    f.order_id,
    f.customer_unique_id,
    f.customer_state,
    f.order_purchase_ts,
    f.delivery_state,
    f.days_since_delivery,
    f.basket_type,
    f.region_late_risk,
    f.region_late_rate_prior,
    f.days_to_promise_at_handover,
    f.alert_near_promise,
    f.alert_high_risk_region,
    f.alert_multi_seller,
    CASE
        WHEN f.alert_multi_seller AND f.alert_near_promise
            THEN 'check_multi_package_and_warn_delay'
        WHEN f.alert_multi_seller
            THEN 'check_multi_package'
        WHEN f.alert_near_promise
            THEN 'warn_delay_near_promise'
        WHEN f.alert_high_risk_region
            THEN 'set_buffer_high_risk_region'
    END AS action
FROM flagged AS f
WHERE f.alert_near_promise
   OR f.alert_high_risk_region
   OR f.alert_multi_seller;

-- 3. Product actions: "Mon nao nen day, mon nao nen dung"
CREATE OR REPLACE VIEW gold.v_product_actions AS
WITH scored AS (
    SELECT
        p.as_of_date,
        p.product_id,
        p.category,
        p.sector,
        p.median_price,
        p.main_seller_id,
        s.seller_prior_bad_rate AS main_seller_bad_rate,
        p.product_recent_orders,
        p.product_growth,
        p.category_growth,
        p.category_season,
        p.product_early_bad_reviews,
        CASE
            WHEN p.product_early_bad_reviews >= 3 THEN 'check_quality'
            WHEN p.product_growth = 'surging' THEN 'push_careful_stock'
            WHEN p.product_recent_orders >= 10
                 OR (p.product_recent_orders >= 5 AND p.category_growth = 'growing')
                THEN 'push'
            WHEN p.category_season IS NOT NULL THEN 'prepare_season'
        END AS action
    FROM gold.product_signals AS p
    LEFT JOIN gold.seller_signals AS s
        ON s.as_of_date = p.as_of_date
       AND s.seller_id = p.main_seller_id
    WHERE p.as_of_date = (SELECT MAX(as_of_date) FROM gold.product_signals)
)
SELECT
    sc.as_of_date,
    sc.product_id,
    sc.category,
    sc.sector,
    sc.median_price,
    sc.main_seller_id,
    sc.main_seller_bad_rate,
    sc.product_recent_orders,
    sc.product_growth,
    sc.category_growth,
    sc.category_season,
    sc.product_early_bad_reviews,
    sc.action
FROM scored AS sc
WHERE sc.action IS NOT NULL;

-- 4. Seller actions: "Ai can ho tro, ai can nhac"
CREATE OR REPLACE VIEW gold.v_seller_actions AS
WITH flagged AS (
    SELECT
        s.as_of_date,
        s.seller_id,
        s.orders_30d,
        s.seller_order_drop,
        s.seller_first_30d_orders,
        s.seller_prior_bad_rate,
        s.seller_age_days,
        s.is_first_order_left_censored,
        (s.seller_order_drop IS NOT NULL AND s.seller_order_drop >= 0.5) AS flag_order_drop,
        (
            s.seller_prior_bad_rate IS NOT NULL
            AND s.seller_prior_bad_rate >= 0.20
            AND s.orders_30d > 0
        ) AS flag_often_criticized,
        (
            s.seller_age_days < 90
            AND NOT s.is_first_order_left_censored
            AND s.seller_first_30d_orders < 4
        ) AS flag_new_low,
        (
            s.seller_age_days < 90
            AND NOT s.is_first_order_left_censored
            AND s.seller_first_30d_orders >= 10
        ) AS flag_new_good
    FROM gold.seller_signals AS s
    WHERE s.as_of_date = (SELECT MAX(as_of_date) FROM gold.seller_signals)
)
SELECT
    f.as_of_date,
    f.seller_id,
    f.orders_30d,
    f.seller_order_drop,
    f.seller_first_30d_orders,
    f.seller_prior_bad_rate,
    f.seller_age_days,
    f.is_first_order_left_censored,
    f.flag_order_drop,
    f.flag_often_criticized,
    f.flag_new_low,
    f.flag_new_good,
    CASE
        WHEN f.flag_order_drop THEN 'order_drop'
        WHEN f.flag_often_criticized THEN 'often_criticized'
        WHEN f.flag_new_low THEN 'new_low'
        WHEN f.flag_new_good THEN 'new_good'
        WHEN f.seller_order_drop IS NOT NULL AND f.seller_order_drop < 0.5 THEN 'stable'
        ELSE 'other'
    END AS segment
FROM flagged AS f;

-- =============================================================================
-- Metadata comments on Gold base tables and all columns
-- =============================================================================

COMMENT ON TABLE gold.customer_signals IS
    'Customer-level M2 profiling signals keyed by (as_of_date, customer_unique_id). Valid order window is 2017-01-01 to as_of_date (default 2018-08-31), excluding canceled, unavailable, and zero-item orders. Historical snapshots are preserved per as_of_date. Contains only customers with at least 1 valid historical order.';

COMMENT ON COLUMN gold.customer_signals.as_of_date IS
    'Snapshot cutoff date (DATE, NOT NULL). All purchase, delivery, and review events are strictly bounded to <= as_of_date to prevent future leakage.';

COMMENT ON COLUMN gold.customer_signals.customer_unique_id IS
    'True customer grain identifier (TEXT, NOT NULL). Do not confuse with per-order customer_id in raw Olist tables.';

COMMENT ON COLUMN gold.customer_signals.monetary_total IS
    'GMV in BRL (NUMERIC(12,2), >= 0) summed from order_items.price for orders delivered on or before as_of_date. Excludes freight_value. Not profit because Olist has no COGS data. Returns 0 when no valid order was delivered by as_of_date.';

COMMENT ON COLUMN gold.customer_signals.customer_sector IS
    'Most frequent sector across real purchases (24-hour merge window), tie-broken by latest purchase timestamp. One of 12 NB03 sectors, ''other'', or ''unknown'' (when every order lacks a product category). Never impute missing categories.';

COMMENT ON COLUMN gold.customer_signals.installment_preference IS
    'Most frequent payment style across valid orders, tie-broken by latest order. Allowed values: ''cc_6plus'' (credit card >= 6 installments), ''cc_2_5x'' (credit card 2-5 installments), ''cc_1x'' (credit card 1 installment), ''boleto'', ''other''.';

COMMENT ON COLUMN gold.customer_signals.customer_status IS
    'Actionability status from the latest valid order as of as_of_date: ''needs_care'' (delivered <= 60d ago and late or 1-2 star review), ''wait'' (undelivered as of cutoff or delivered < 14d ago without issue), ''ready_to_reoffer'' (delivered 14-60d ago without issue), ''dormant'' (delivered > 60d ago).';

COMMENT ON COLUMN gold.customer_signals.last_monthly_payment IS
    'Estimated monthly credit-card installment amount in BRL (NUMERIC(12,2), >= 0) for the latest valid order, computed on credit_card rows only (not mixed voucher/boleto payment_total). NULL if the latest order did not use credit_card.';

COMMENT ON COLUMN gold.customer_signals.days_since_delivery IS
    'Whole days elapsed from order_delivered_ts to end of as_of_date (INTEGER, >= 0) for the customer latest valid order. NULL when the latest order was not delivered on or before as_of_date.';

COMMENT ON COLUMN gold.customer_signals.last_installments IS
    'max_installments of the customer latest valid order when primary_payment_type = ''credit_card'' and max_installments >= 1 (INTEGER, >= 1). NULL otherwise.';

COMMENT ON TABLE gold.order_signals IS
    'Order-level M2 profiling signals keyed by (as_of_date, order_id). Includes valid orders purchased from 2017-01-01 to as_of_date (excluding canceled, unavailable, and zero-item orders). Late-delivery logic excludes has_timestamp_anomaly and missing delivery_delay_days.';

COMMENT ON COLUMN gold.order_signals.as_of_date IS
    'Snapshot cutoff date (DATE, NOT NULL). Events after as_of_date are treated as unobserved to prevent future leakage.';

COMMENT ON COLUMN gold.order_signals.order_id IS
    'Unique valid order identifier (TEXT, NOT NULL).';

COMMENT ON COLUMN gold.order_signals.basket_type IS
    'Order basket complexity known at purchase time: ''1_item'', ''multi_item_same_seller'', or ''multi_seller'' (2+ distinct sellers, associated with higher 1-2 star risk due to split shipments under one delivery timestamp).';

COMMENT ON COLUMN gold.order_signals.region_late_risk IS
    'Customer state late-delivery risk prior relative to marketplace average using orders delivered strictly before the order purchase month (Empirical Bayes m = 20). Allowed values: ''high_risk'', ''low_risk'', or NULL when marketplace history has < 500 delivered orders.';

COMMENT ON COLUMN gold.order_signals.days_to_promise_at_handover IS
    'Integer calendar days from carrier handover date (order_carrier_ts) to estimated delivery date (order_estimated_ts). Negative means handed over past the promised date. Values <= 3 flag near-promise risk. NULL if not handed over by as_of_date or if has_timestamp_anomaly is true.';

COMMENT ON COLUMN gold.order_signals.region_late_rate_prior IS
    'Smoothed prior late-delivery rate (NUMERIC(5,4), 0 to 1) for customer_state computed strictly from deliveries before the order purchase month (Empirical Bayes m = 20). NULL when marketplace history has < 500 delivered orders.';

COMMENT ON COLUMN gold.order_signals.customer_unique_id IS
    'True customer grain identifier (TEXT, NOT NULL) associated with the order.';

COMMENT ON COLUMN gold.order_signals.customer_state IS
    'Two-letter Brazilian state code (UF) of the customer address. NULL if unavailable.';

COMMENT ON COLUMN gold.order_signals.order_purchase_ts IS
    'Order purchase timestamp (TIMESTAMP, NOT NULL), within 2017-01-01 to end of as_of_date.';

COMMENT ON COLUMN gold.order_signals.delivery_state IS
    'Delivery progress observed as of as_of_date (never trusts order_status alone because 59 orders bought pre-cutoff delivered post-cutoff): ''delivered'', ''in_transit'', or ''awaiting_handover''.';

COMMENT ON COLUMN gold.order_signals.days_since_delivery IS
    'Whole days elapsed since order_delivered_ts as of end of as_of_date (INTEGER, >= 0). NULL unless delivery_state = ''delivered''.';

COMMENT ON TABLE gold.product_signals IS
    'Product-level M2 profiling signals keyed by (as_of_date, product_id). Covers products with at least 1 valid order in 2017-01-01 to as_of_date (never-sold products do not exist in Olist). Category-level signals are attached onto each product.';

COMMENT ON COLUMN gold.product_signals.as_of_date IS
    'Snapshot cutoff date (DATE, NOT NULL). All order and review inputs are bounded to <= as_of_date.';

COMMENT ON COLUMN gold.product_signals.product_id IS
    'Unique product identifier (TEXT, NOT NULL) for historically sold products.';

COMMENT ON COLUMN gold.product_signals.product_recent_orders IS
    'Distinct valid orders containing this product in the 28 days ending on as_of_date (INTEGER, >= 0). Thresholds: >= 10 hot, 5-9 steady, 0 indicates inactivity in the window rather than out-of-stock.';

COMMENT ON COLUMN gold.product_signals.product_growth IS
    'Relative 4-week growth tier computed only within the top 5% most-ordered products over the recent 28 days vs prior 8-week average: ''surging'' (top quartile), ''steady'' (middle quartiles), ''cooling'' (bottom quartile). NULL outside top 5%.';

COMMENT ON COLUMN gold.product_signals.category_growth IS
    'Category share ratio comparing recent 4 weeks vs prior 8-week 4-week average for categories averaging >= 20 orders per 4 weeks: ''growing'' (top quartile), ''stable'' (middle), ''declining'' (bottom quartile). NULL for small categories or missing category.';

COMMENT ON COLUMN gold.product_signals.category_season IS
    'Comma-separated sorted list of holiday codes where the category met lift >= 1.15x, z >= 1.6, and >= 30 orders (2 years required when 2 seasons exist, or top 5 for black_friday). Valid codes include valentines_br, mothers_day, fathers_day, childrens_day, black_friday, christmas. NULL if non-seasonal or missing category.';

COMMENT ON COLUMN gold.product_signals.product_early_bad_reviews IS
    'Count of 1-2 star reviews among the first 10 valid reviews of single-item on-time orders (INTEGER, 0 to 10). Values >= 3 flag quality check. Excludes has_review_before_purchase and has_timestamp_anomaly. NULL if fewer than 10 qualifying reviews exist.';

COMMENT ON COLUMN gold.product_signals.category IS
    'English product category name (TEXT, NOT NULL). Missing original categories are mapped to ''unknown'' (610 products, ~1.30% of GMV) so category totals reconcile to 100%.';

COMMENT ON COLUMN gold.product_signals.sector IS
    'Mapped NB03 sector group (TEXT, NOT NULL). One of 12 sectors, ''other'', or ''unknown''.';

COMMENT ON COLUMN gold.product_signals.median_price IS
    'Median item price in BRL (NUMERIC(12,2), >= 0) across valid orders for this product. Excludes freight_value and does not represent profit or margin.';

COMMENT ON COLUMN gold.product_signals.main_seller_id IS
    'Primary seller_id fulfilling this product (TEXT, NOT NULL), used to join seller quality context from gold.seller_signals.';

COMMENT ON TABLE gold.seller_signals IS
    'Seller-level M2 profiling signals keyed by (as_of_date, seller_id). Covers sellers with at least 1 valid order in 2017-01-01 to as_of_date (zero-order sellers do not exist in Olist).';

COMMENT ON COLUMN gold.seller_signals.as_of_date IS
    'Snapshot cutoff date (DATE, NOT NULL). All order and review inputs are bounded to <= as_of_date.';

COMMENT ON COLUMN gold.seller_signals.seller_id IS
    'Unique anonymized seller identifier (TEXT, NOT NULL).';

COMMENT ON COLUMN gold.seller_signals.seller_order_drop IS
    'Fractional drop in distinct orders during the last 30 days vs the monthly average of the prior 60 days: 1 - n30 / base30 (NUMERIC(8,4), <= 1). Negative values indicate growth, >= 0.5 indicates losing at least half of prior volume. NULL when prior 60d monthly average is < 5 orders.';

COMMENT ON COLUMN gold.seller_signals.seller_first_30d_orders IS
    'Distinct valid orders in the first 30 days from the seller first observed order (INTEGER, >= 1). Provisional when seller_age_days < 30. Interpret alongside is_first_order_left_censored.';

COMMENT ON COLUMN gold.seller_signals.seller_prior_bad_rate IS
    'Share of reviewed valid orders rated 1-2 stars (NUMERIC(5,4), 0 to 1) across all (seller_id, order_id) pairs up to as_of_date, excluding has_review_before_purchase. Multi-seller orders are attributed to each participating seller. Values >= 0.20 warrant attention. NULL if fewer than 10 reviewed orders.';

COMMENT ON COLUMN gold.seller_signals.seller_age_days IS
    'Whole days elapsed since the seller first observed valid order to end of as_of_date (INTEGER, >= 0).';

COMMENT ON COLUMN gold.seller_signals.is_first_order_left_censored IS
    'TRUE when the seller first observed valid order occurred in 2017-01 (before 2017-02-01), meaning the seller may have already been active before the usable 2017-01 window. Exclude TRUE rows when analyzing new-seller ramp cohorts.';

COMMENT ON COLUMN gold.seller_signals.orders_30d IS
    'Distinct valid orders in the 30 days ending on as_of_date (INTEGER, >= 0). A value of 0 is an inactivity proxy, not confirmed out-of-stock or permanent churn.';

-- =============================================================================
-- Metadata comments on Gold combined views and all columns
-- =============================================================================

COMMENT ON VIEW gold.v_customer_actions IS
    'Latest-snapshot customer outreach action view (contact timing, suggested same-sector product, and price display format). Recommendations attach only to ready_to_reoffer customers outside unknown/other sectors when a qualifying top product exists in the same sector.';

COMMENT ON COLUMN gold.v_customer_actions.as_of_date IS
    'Latest snapshot date from gold.customer_signals.';

COMMENT ON COLUMN gold.v_customer_actions.customer_unique_id IS
    'True customer grain identifier.';

COMMENT ON COLUMN gold.v_customer_actions.monetary_total IS
    'Historical delivered GMV in BRL (price only, excludes freight, not profit).';

COMMENT ON COLUMN gold.v_customer_actions.customer_sector IS
    'Customer primary NB03 sector (12 sectors, ''other'', or ''unknown'').';

COMMENT ON COLUMN gold.v_customer_actions.installment_preference IS
    'Customer dominant payment style (''cc_6plus'', ''cc_2_5x'', ''cc_1x'', ''boleto'', ''other'').';

COMMENT ON COLUMN gold.v_customer_actions.customer_status IS
    'Customer status as of as_of_date (''needs_care'', ''wait'', ''ready_to_reoffer'', ''dormant'').';

COMMENT ON COLUMN gold.v_customer_actions.days_since_delivery IS
    'Days since latest delivered order, or NULL if not delivered by as_of_date.';

COMMENT ON COLUMN gold.v_customer_actions.last_monthly_payment IS
    'Monthly credit-card installment payment in BRL on the latest order, or NULL if non-card.';

COMMENT ON COLUMN gold.v_customer_actions.last_installments IS
    'Credit-card installment count on the latest order (>= 1), or NULL if non-card.';

COMMENT ON COLUMN gold.v_customer_actions.action IS
    'Mapped outreach action: ''care_contact'' (needs_care), ''reoffer'' (ready_to_reoffer), ''hold'' (wait), or ''low_priority'' (dormant).';

COMMENT ON COLUMN gold.v_customer_actions.suggested_product_id IS
    'Top eligible product_id from the customer sector (product_recent_orders >= 5, early bad < 3 or NULL, category_growth <> declining or NULL, main seller bad rate < 0.20 or NULL). NULL unless ready_to_reoffer with an eligible same-sector product.';

COMMENT ON COLUMN gold.v_customer_actions.suggested_category IS
    'English category of suggested_product_id, or NULL when no product is recommended.';

COMMENT ON COLUMN gold.v_customer_actions.suggested_price IS
    'Median item price in BRL of suggested_product_id (excludes freight), or NULL when no product is recommended.';

COMMENT ON COLUMN gold.v_customer_actions.price_display_mode IS
    'Suggested price display format: ''monthly_installment'' for cc_6plus/cc_2_5x customers with last_installments >= 2, otherwise ''full_price''.';

COMMENT ON COLUMN gold.v_customer_actions.suggested_monthly_price IS
    'Estimated monthly price (suggested_price / last_installments rounded to 2 decimals) when price_display_mode = ''monthly_installment'' and a product is suggested, otherwise NULL.';

COMMENT ON COLUMN gold.v_customer_actions.has_recommendation IS
    'TRUE when a qualifying same-sector product was attached (suggested_product_id IS NOT NULL).';

COMMENT ON VIEW gold.v_order_alerts IS
    'Latest-snapshot operational alert view for orders likely to arrive late or arrive incomplete (undelivered orders plus multi_seller orders delivered within the last 7 days). Only rows matching at least one alert flag are returned.';

COMMENT ON COLUMN gold.v_order_alerts.as_of_date IS
    'Latest snapshot date from gold.order_signals.';

COMMENT ON COLUMN gold.v_order_alerts.order_id IS
    'Unique valid order identifier.';

COMMENT ON COLUMN gold.v_order_alerts.customer_unique_id IS
    'True customer grain identifier.';

COMMENT ON COLUMN gold.v_order_alerts.customer_state IS
    'Customer two-letter Brazilian state code (UF).';

COMMENT ON COLUMN gold.v_order_alerts.order_purchase_ts IS
    'Order purchase timestamp.';

COMMENT ON COLUMN gold.v_order_alerts.delivery_state IS
    'Observed delivery state at as_of_date (''delivered'', ''in_transit'', ''awaiting_handover'').';

COMMENT ON COLUMN gold.v_order_alerts.days_since_delivery IS
    'Days since delivery for delivered multi_seller orders (0 to 7), or NULL for undelivered orders.';

COMMENT ON COLUMN gold.v_order_alerts.basket_type IS
    'Order basket type (''1_item'', ''multi_item_same_seller'', ''multi_seller'').';

COMMENT ON COLUMN gold.v_order_alerts.region_late_risk IS
    'Prior state late-delivery risk tier (''high_risk'', ''low_risk'', or NULL).';

COMMENT ON COLUMN gold.v_order_alerts.region_late_rate_prior IS
    'Empirical Bayes smoothed prior late rate for customer_state (0 to 1, or NULL).';

COMMENT ON COLUMN gold.v_order_alerts.days_to_promise_at_handover IS
    'Calendar days remaining to estimated delivery date at carrier handover (NULL if not handed over or timestamp anomaly).';

COMMENT ON COLUMN gold.v_order_alerts.alert_near_promise IS
    'TRUE for undelivered orders with non-null days_to_promise_at_handover <= 3.';

COMMENT ON COLUMN gold.v_order_alerts.alert_high_risk_region IS
    'TRUE for undelivered orders where region_late_risk = ''high_risk''. FALSE when NULL or low_risk.';

COMMENT ON COLUMN gold.v_order_alerts.alert_multi_seller IS
    'TRUE for multi_seller orders (higher risk of partial shipment complaints under a single delivery timestamp).';

COMMENT ON COLUMN gold.v_order_alerts.action IS
    'Highest-priority alert action: ''check_multi_package_and_warn_delay'', ''check_multi_package'', ''warn_delay_near_promise'', or ''set_buffer_high_risk_region''.';

COMMENT ON VIEW gold.v_product_actions IS
    'Latest-snapshot merchandising action view showing products to audit for quality, push carefully, push, or prepare for upcoming seasons. Rows with no action are excluded.';

COMMENT ON COLUMN gold.v_product_actions.as_of_date IS
    'Latest snapshot date from gold.product_signals.';

COMMENT ON COLUMN gold.v_product_actions.product_id IS
    'Unique product identifier.';

COMMENT ON COLUMN gold.v_product_actions.category IS
    'English product category name (''unknown'' when missing in source).';

COMMENT ON COLUMN gold.v_product_actions.sector IS
    'Mapped NB03 sector group (12 sectors, ''other'', or ''unknown'').';

COMMENT ON COLUMN gold.v_product_actions.median_price IS
    'Median item price in BRL (excludes freight, not profit).';

COMMENT ON COLUMN gold.v_product_actions.main_seller_id IS
    'Primary seller_id fulfilling this product.';

COMMENT ON COLUMN gold.v_product_actions.main_seller_bad_rate IS
    'Main seller prior 1-2 star review rate joined on matching as_of_date (NULL if seller has < 10 reviewed orders).';

COMMENT ON COLUMN gold.v_product_actions.product_recent_orders IS
    'Orders containing this product in the recent 28-day window.';

COMMENT ON COLUMN gold.v_product_actions.product_growth IS
    'Top-5% product growth label (''surging'', ''steady'', ''cooling'', or NULL).';

COMMENT ON COLUMN gold.v_product_actions.category_growth IS
    'Category share growth label (''growing'', ''stable'', ''declining'', or NULL).';

COMMENT ON COLUMN gold.v_product_actions.category_season IS
    'Comma-separated seasonal holiday codes, or NULL if non-seasonal.';

COMMENT ON COLUMN gold.v_product_actions.product_early_bad_reviews IS
    'Count of 1-2 star reviews in the first 10 single-item on-time reviews (0 to 10, or NULL).';

COMMENT ON COLUMN gold.v_product_actions.action IS
    'Highest-priority merchandising action: ''check_quality'' (early bad >= 3), ''push_careful_stock'' (surging), ''push'' (recent >= 10 or recent >= 5 in growing category), or ''prepare_season'' (seasonal category).';

COMMENT ON VIEW gold.v_seller_actions IS
    'Latest-snapshot seller management view covering 100% of active historical sellers. Provides non-exclusive risk/onboarding flags alongside a single prioritized segment.';

COMMENT ON COLUMN gold.v_seller_actions.as_of_date IS
    'Latest snapshot date from gold.seller_signals.';

COMMENT ON COLUMN gold.v_seller_actions.seller_id IS
    'Unique anonymized seller identifier.';

COMMENT ON COLUMN gold.v_seller_actions.orders_30d IS
    'Orders fulfilled in the last 30 days (0 is an inactivity proxy, not confirmed out-of-stock).';

COMMENT ON COLUMN gold.v_seller_actions.seller_order_drop IS
    'Fractional drop in 30d orders vs prior 60d monthly average (<= 1, negative means growth, NULL if prior average < 5).';

COMMENT ON COLUMN gold.v_seller_actions.seller_first_30d_orders IS
    'Orders during the seller first 30 observed days (>= 1).';

COMMENT ON COLUMN gold.v_seller_actions.seller_prior_bad_rate IS
    'Share of reviewed valid orders rated 1-2 stars (0 to 1, NULL if < 10 reviewed orders).';

COMMENT ON COLUMN gold.v_seller_actions.seller_age_days IS
    'Days elapsed since first observed valid order.';

COMMENT ON COLUMN gold.v_seller_actions.is_first_order_left_censored IS
    'TRUE if first observed order fell in 2017-01 (potentially active before usable window).';

COMMENT ON COLUMN gold.v_seller_actions.flag_order_drop IS
    'TRUE when seller_order_drop is non-null and >= 0.5 (lost at least half of prior volume).';

COMMENT ON COLUMN gold.v_seller_actions.flag_often_criticized IS
    'TRUE when seller_prior_bad_rate >= 0.20 and orders_30d > 0.';

COMMENT ON COLUMN gold.v_seller_actions.flag_new_low IS
    'TRUE for non-left-censored sellers with seller_age_days < 90 and seller_first_30d_orders < 4.';

COMMENT ON COLUMN gold.v_seller_actions.flag_new_good IS
    'TRUE for non-left-censored sellers with seller_age_days < 90 and seller_first_30d_orders >= 10.';

COMMENT ON COLUMN gold.v_seller_actions.segment IS
    'Single prioritized seller segment summing to 100% of sellers: ''order_drop'', ''often_criticized'', ''new_low'', ''new_good'', ''stable'' (order_drop < 0.5), or ''other''.';

GRANT SELECT ON gold.v_customer_actions, gold.v_order_alerts, gold.v_product_actions, gold.v_seller_actions TO agent_reader;

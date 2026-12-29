-- Fix the action views from 005 and add the two columns they need.
-- 004/005 are already applied on team databases, so changes go here. New columns stay nullable:
-- snapshots loaded before this migration are filled in by re-running `--stage gold`.
-- New view columns are appended at the end because CREATE OR REPLACE VIEW cannot reorder columns.

ALTER TABLE gold.customer_signals ADD COLUMN IF NOT EXISTS purchased_product_ids TEXT[];
ALTER TABLE gold.order_signals ADD COLUMN IF NOT EXISTS order_estimated_ts TIMESTAMP;

-- 1. Suggest the best same-sector product the customer has not bought yet.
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
ranked_products AS MATERIALIZED (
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
LEFT JOIN LATERAL (
    SELECT rp.product_id, rp.category, rp.median_price
    FROM ranked_products AS rp
    WHERE c.customer_status = 'ready_to_reoffer'
      AND rp.sector = c.customer_sector
      AND NOT (rp.product_id = ANY (COALESCE(c.purchased_product_ids, '{}'::TEXT[])))
    ORDER BY rp.rn
    LIMIT 1
) AS tp ON TRUE
WHERE c.as_of_date = (SELECT MAX(as_of_date) FROM gold.customer_signals);

-- 2. Flag undelivered orders already past the promised date.
CREATE OR REPLACE VIEW gold.v_order_alerts AS
WITH base AS (
    SELECT
        s.*,
        CASE
            WHEN s.delivery_state <> 'delivered'
             AND s.order_estimated_ts IS NOT NULL
                THEN GREATEST(s.as_of_date - s.order_estimated_ts::DATE, 0)
        END AS days_overdue
    FROM gold.order_signals AS s
    WHERE s.as_of_date = (SELECT MAX(as_of_date) FROM gold.order_signals)
),
flagged AS (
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
        (o.basket_type = 'multi_seller') AS alert_multi_seller,
        o.order_estimated_ts,
        o.days_overdue,
        COALESCE(o.days_overdue > 0, FALSE) AS alert_overdue
    FROM base AS o
    WHERE o.delivery_state <> 'delivered'
       OR (
           o.basket_type = 'multi_seller'
           AND o.days_since_delivery BETWEEN 0 AND 7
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
        WHEN f.alert_overdue AND f.days_overdue > 30
            THEN 'investigate_stuck_order'
        WHEN f.alert_overdue
            THEN 'contact_overdue'
        WHEN f.alert_multi_seller AND f.alert_near_promise
            THEN 'check_multi_package_and_warn_delay'
        WHEN f.alert_multi_seller
            THEN 'check_multi_package'
        WHEN f.alert_near_promise
            THEN 'warn_delay_near_promise'
        WHEN f.alert_high_risk_region
            THEN 'set_buffer_high_risk_region'
    END AS action,
    f.order_estimated_ts,
    f.days_overdue,
    f.alert_overdue
FROM flagged AS f
WHERE f.alert_overdue
   OR f.alert_near_promise
   OR f.alert_high_risk_region
   OR f.alert_multi_seller;

-- 3. Stop pushing products of badly rated sellers, cooling products and unsold seasonal products.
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
            WHEN s.seller_prior_bad_rate >= 0.20
                 AND (p.product_growth IS NOT NULL OR p.product_recent_orders >= 5)
                THEN 'pause_ads_bad_seller'
            WHEN p.product_growth = 'cooling' THEN 'watch_cooling'
            WHEN p.product_growth = 'surging' THEN 'push_careful_stock'
            WHEN p.product_recent_orders >= 10
                 OR (p.product_recent_orders >= 5 AND p.category_growth = 'growing')
                THEN 'push'
            WHEN p.category_season IS NOT NULL
                 AND p.product_recent_orders >= 1
                 AND COALESCE(s.seller_prior_bad_rate, 0) < 0.20
                THEN 'prepare_season'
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

-- 4. Label a new seller as low only after a full 30-day window.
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
            s.seller_age_days >= 30
            AND s.seller_age_days < 90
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

COMMENT ON VIEW gold.v_customer_actions IS
    'Latest-snapshot customer outreach action view (contact timing, suggested same-sector product the customer has not bought yet, and price display format). Recommendations attach only to ready_to_reoffer customers outside unknown/other sectors when a qualifying product exists in the same sector.';
COMMENT ON VIEW gold.v_order_alerts IS
    'Latest-snapshot operational alert view for overdue/stuck undelivered orders, undelivered orders likely to arrive late, and multi_seller orders delivered within the last 7 days. Note: gold.order_signals omits order_status, so investigate_stuck_order mixes stuck statuses with delivered orders missing order_delivered_ts. Only rows matching at least one alert flag are returned.';
COMMENT ON VIEW gold.v_product_actions IS
    'Latest-snapshot merchandising action view showing products to audit for quality, pause/avoid pushing due to bad main seller ratings, watch while cooling, push carefully, push, or prepare for upcoming seasons. Rows with no action are excluded.';
COMMENT ON COLUMN gold.customer_signals.purchased_product_ids IS
    'Distinct product_id values the customer bought in valid orders up to as_of_date. Used to avoid suggesting a product again.';
COMMENT ON COLUMN gold.order_signals.order_estimated_ts IS
    'Delivery date promised to the customer at purchase time.';
COMMENT ON COLUMN gold.v_customer_actions.suggested_product_id IS
    'Best eligible product_id in the customer sector that the customer has not bought (product_recent_orders >= 5, early bad < 3 or NULL, category_growth <> declining or NULL, main seller bad rate < 0.20 or NULL). NULL unless ready_to_reoffer with an eligible product.';
COMMENT ON COLUMN gold.v_order_alerts.order_estimated_ts IS
    'Delivery date promised to the customer at purchase time.';
COMMENT ON COLUMN gold.v_order_alerts.days_overdue IS
    'Days past the promised date at as_of_date for undelivered orders (0 if not yet due). NULL for delivered orders or when order_estimated_ts is missing.';
COMMENT ON COLUMN gold.v_order_alerts.alert_overdue IS
    'TRUE for undelivered orders already past the promised date at as_of_date.';
COMMENT ON COLUMN gold.v_order_alerts.alert_near_promise IS
    'Non-exclusive diagnostic flag: TRUE for undelivered orders with non-null days_to_promise_at_handover <= 3 (regardless of overdue status; action prioritizes overdue first).';
COMMENT ON COLUMN gold.v_order_alerts.alert_high_risk_region IS
    'Non-exclusive diagnostic flag: TRUE for undelivered orders where region_late_risk = ''high_risk'' (regardless of overdue status; action prioritizes overdue first). FALSE when NULL or low_risk.';
COMMENT ON COLUMN gold.v_order_alerts.action IS
    'Highest-priority alert action: ''investigate_stuck_order'' (over 30 days overdue), ''contact_overdue'' (1 to 30 days overdue), ''check_multi_package_and_warn_delay'', ''check_multi_package'', ''warn_delay_near_promise'', or ''set_buffer_high_risk_region''.';
COMMENT ON COLUMN gold.v_product_actions.action IS
    'Highest-priority merchandising action: ''check_quality'' (early bad >= 3), ''pause_ads_bad_seller'' (avoid/hold ads on selling product whose main seller bad rate >= 0.20; Olist has no ad spend log), ''watch_cooling'' (cooling), ''push_careful_stock'' (surging), ''push'' (recent >= 10 or recent >= 5 in growing category), or ''prepare_season'' (seasonal category, sold in the last 28 days, main seller bad rate < 0.20 or NULL).';
COMMENT ON COLUMN gold.v_seller_actions.flag_new_low IS
    'TRUE for non-left-censored sellers with seller_age_days from 30 to 89 and seller_first_30d_orders < 4.';

GRANT SELECT ON gold.v_customer_actions, gold.v_order_alerts, gold.v_product_actions, gold.v_seller_actions TO agent_reader;

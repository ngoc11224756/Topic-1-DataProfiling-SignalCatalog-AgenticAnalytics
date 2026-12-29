-- Read-only snapshot reconciliation & DQ diagnostic report for PostgreSQL Gold layer.
-- Usage (Windows PowerShell):
--   Get-Content -Raw scripts/gold_snapshot_report.sql | docker exec -i olist_dw sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB'

\echo '=== 1. Snapshot Summary: Latest as_of_date, Row Counts & Total GMV ==='
WITH customer_stats AS (
    SELECT
        MAX(as_of_date) AS latest_as_of_date,
        COUNT(DISTINCT as_of_date) AS snapshot_count
    FROM gold.customer_signals
),
order_stats AS (
    SELECT
        MAX(as_of_date) AS latest_as_of_date,
        COUNT(DISTINCT as_of_date) AS snapshot_count
    FROM gold.order_signals
),
product_stats AS (
    SELECT
        MAX(as_of_date) AS latest_as_of_date,
        COUNT(DISTINCT as_of_date) AS snapshot_count
    FROM gold.product_signals
),
seller_stats AS (
    SELECT
        MAX(as_of_date) AS latest_as_of_date,
        COUNT(DISTINCT as_of_date) AS snapshot_count
    FROM gold.seller_signals
)
SELECT
    'gold.customer_signals' AS table_name,
    st.latest_as_of_date,
    st.snapshot_count,
    COUNT(t.customer_unique_id) AS row_count_latest,
    SUM(t.monetary_total) AS total_gmv_brl
FROM customer_stats AS st
LEFT JOIN gold.customer_signals AS t
    ON t.as_of_date = st.latest_as_of_date
GROUP BY st.latest_as_of_date, st.snapshot_count
UNION ALL
SELECT
    'gold.order_signals',
    st.latest_as_of_date,
    st.snapshot_count,
    COUNT(t.order_id),
    NULL::NUMERIC
FROM order_stats AS st
LEFT JOIN gold.order_signals AS t
    ON t.as_of_date = st.latest_as_of_date
GROUP BY st.latest_as_of_date, st.snapshot_count
UNION ALL
SELECT
    'gold.product_signals',
    st.latest_as_of_date,
    st.snapshot_count,
    COUNT(t.product_id),
    NULL::NUMERIC
FROM product_stats AS st
LEFT JOIN gold.product_signals AS t
    ON t.as_of_date = st.latest_as_of_date
GROUP BY st.latest_as_of_date, st.snapshot_count
UNION ALL
SELECT
    'gold.seller_signals',
    st.latest_as_of_date,
    st.snapshot_count,
    COUNT(t.seller_id),
    NULL::NUMERIC
FROM seller_stats AS st
LEFT JOIN gold.seller_signals AS t
    ON t.as_of_date = st.latest_as_of_date
GROUP BY st.latest_as_of_date, st.snapshot_count
ORDER BY table_name;

\echo ''
\echo '=== 2a. Customer Breakdown: customer_status (latest snapshot) ==='
SELECT
    customer_status,
    COUNT(*) AS customer_count,
    ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS pct
FROM gold.customer_signals
WHERE as_of_date = (SELECT MAX(as_of_date) FROM gold.customer_signals)
GROUP BY customer_status
ORDER BY customer_count DESC, customer_status ASC;

\echo ''
\echo '=== 2b. Customer Breakdown: gold.v_customer_actions by action ==='
SELECT
    action,
    COUNT(*) AS customer_count,
    ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS pct
FROM gold.v_customer_actions
GROUP BY action
ORDER BY customer_count DESC, action ASC;

\echo ''
\echo '=== 2c. Customer Breakdown: reoffer recommendation coverage ==='
SELECT
    COUNT(*) AS ready_to_reoffer_customers,
    COUNT(*) FILTER (WHERE has_recommendation) AS with_recommendation,
    COUNT(*) FILTER (WHERE NOT has_recommendation) AS without_recommendation,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE has_recommendation) / NULLIF(COUNT(*), 0),
        2
    ) AS coverage_pct
FROM gold.v_customer_actions
WHERE customer_status = 'ready_to_reoffer';

\echo ''
\echo '=== 2d. Customer Breakdown: Suggested products per sector ==='
SELECT
    customer_sector AS sector,
    suggested_product_id,
    suggested_category,
    suggested_price,
    COUNT(*) AS customer_count
FROM gold.v_customer_actions
WHERE has_recommendation
GROUP BY customer_sector, suggested_product_id, suggested_category, suggested_price
ORDER BY sector ASC, customer_count DESC, suggested_product_id ASC;

\echo ''
\echo '=== 3a. Order Breakdown: delivery_state across gold.order_signals ==='
SELECT
    delivery_state,
    COUNT(*) AS order_count,
    ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS pct
FROM gold.order_signals
WHERE as_of_date = (SELECT MAX(as_of_date) FROM gold.order_signals)
GROUP BY delivery_state
ORDER BY order_count DESC, delivery_state ASC;

\echo ''
\echo '=== 3b. Order Alerts: gold.v_order_alerts by action ==='
SELECT
    action,
    COUNT(*) AS order_count,
    ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS pct_of_alerts
FROM gold.v_order_alerts
GROUP BY action
ORDER BY order_count DESC, action ASC;

\echo ''
\echo '=== 3c. Order Alerts: Individual flag totals (non-exclusive) ==='
SELECT
    COUNT(*) AS total_alerted_orders,
    COUNT(*) FILTER (WHERE alert_overdue) AS alert_overdue_count,
    COUNT(*) FILTER (WHERE alert_near_promise) AS alert_near_promise_count,
    COUNT(*) FILTER (WHERE alert_high_risk_region) AS alert_high_risk_region_count,
    COUNT(*) FILTER (WHERE alert_multi_seller) AS alert_multi_seller_count
FROM gold.v_order_alerts;

\echo ''
\echo '=== 4a. Product Breakdown: product_recent_orders buckets ==='
WITH bucketed AS (
    SELECT
        CASE
            WHEN product_recent_orders >= 10 THEN 'hot (>=10)'
            WHEN product_recent_orders >= 5 THEN 'steady (5-9)'
            WHEN product_recent_orders >= 1 THEN 'low (1-4)'
            ELSE 'none (0)'
        END AS order_bucket,
        CASE
            WHEN product_recent_orders >= 10 THEN 1
            WHEN product_recent_orders >= 5 THEN 2
            WHEN product_recent_orders >= 1 THEN 3
            ELSE 4
        END AS sort_order
    FROM gold.product_signals
    WHERE as_of_date = (SELECT MAX(as_of_date) FROM gold.product_signals)
)
SELECT
    order_bucket,
    COUNT(*) AS product_count,
    ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS pct
FROM bucketed
GROUP BY order_bucket, sort_order
ORDER BY sort_order ASC;

\echo ''
\echo '=== 4b. Product Breakdown: product_growth ==='
SELECT
    COALESCE(product_growth, '(null)') AS product_growth,
    COUNT(*) AS product_count,
    ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS pct
FROM gold.product_signals
WHERE as_of_date = (SELECT MAX(as_of_date) FROM gold.product_signals)
GROUP BY product_growth
ORDER BY product_count DESC, product_growth ASC;

\echo ''
\echo '=== 4c. Product Breakdown: category_growth ==='
SELECT
    COALESCE(category_growth, '(null)') AS category_growth,
    COUNT(*) AS product_count,
    ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS pct
FROM gold.product_signals
WHERE as_of_date = (SELECT MAX(as_of_date) FROM gold.product_signals)
GROUP BY category_growth
ORDER BY product_count DESC, category_growth ASC;

\echo ''
\echo '=== 4d. Product Breakdown: product_early_bad_reviews summary ==='
SELECT
    COUNT(*) FILTER (WHERE product_early_bad_reviews >= 3) AS early_bad_ge_3,
    COUNT(*) FILTER (WHERE product_early_bad_reviews BETWEEN 0 AND 2) AS early_bad_0_to_2,
    COUNT(*) FILTER (WHERE product_early_bad_reviews IS NULL) AS early_bad_null,
    COUNT(*) AS total_products
FROM gold.product_signals
WHERE as_of_date = (SELECT MAX(as_of_date) FROM gold.product_signals);

\echo ''
\echo '=== 4e. Product Breakdown: category_season (non-null) ==='
SELECT
    category_season,
    COUNT(*) AS product_count
FROM gold.product_signals
WHERE as_of_date = (SELECT MAX(as_of_date) FROM gold.product_signals)
  AND category_season IS NOT NULL
GROUP BY category_season
ORDER BY product_count DESC, category_season ASC;

\echo ''
\echo '=== 4f. Product Actions: gold.v_product_actions by action ==='
SELECT
    action,
    COUNT(*) AS product_count,
    ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS pct_of_actions
FROM gold.v_product_actions
GROUP BY action
ORDER BY product_count DESC, action ASC;

\echo ''
\echo '=== 5a. Seller Breakdown: gold.v_seller_actions by segment ==='
SELECT
    segment,
    COUNT(*) AS seller_count,
    ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS pct
FROM gold.v_seller_actions
GROUP BY segment
ORDER BY seller_count DESC, segment ASC;

\echo ''
\echo '=== 5b. Seller Breakdown: Non-exclusive flags & bad rate comparison ==='
SELECT
    COUNT(*) AS total_sellers,
    COUNT(*) FILTER (WHERE flag_order_drop) AS flag_order_drop_count,
    COUNT(*) FILTER (WHERE flag_often_criticized) AS flag_often_criticized_count,
    COUNT(*) FILTER (WHERE flag_new_low) AS flag_new_low_count,
    COUNT(*) FILTER (WHERE flag_new_good) AS flag_new_good_count,
    COUNT(*) FILTER (WHERE seller_prior_bad_rate IS NOT NULL) AS eligible_bad_rate_sellers,
    COUNT(*) FILTER (
        WHERE seller_prior_bad_rate IS NOT NULL AND seller_prior_bad_rate >= 0.20
    ) AS bad_rate_ge_020_all_eligible,
    COUNT(*) FILTER (
        WHERE seller_prior_bad_rate IS NOT NULL
          AND seller_prior_bad_rate >= 0.20
          AND orders_30d > 0
    ) AS bad_rate_ge_020_active_30d
FROM gold.v_seller_actions;

\echo ''
\echo '=== 6a. Audit: Latest 5 gold_batch runs in dq.pipeline_runs ==='
SELECT
    run_id,
    dataset_version,
    as_of_date,
    status,
    orders_count,
    customers_count,
    started_at,
    finished_at,
    notes
FROM dq.pipeline_runs
WHERE ingest_mode = 'gold_batch'
ORDER BY started_at DESC
LIMIT 5;

\echo ''
\echo '=== 6b. Audit: DQ summary by severity & passed (latest gold_batch run) ==='
WITH latest_run AS (
    SELECT run_id
    FROM dq.pipeline_runs
    WHERE ingest_mode = 'gold_batch'
    ORDER BY started_at DESC
    LIMIT 1
)
SELECT
    r.severity,
    r.passed,
    COUNT(*) AS check_count
FROM dq.dq_check_results AS r
JOIN latest_run AS lr ON lr.run_id = r.run_id
GROUP BY r.severity, r.passed
ORDER BY r.severity ASC, r.passed DESC;

\echo ''
\echo '=== 6c. Audit: Failed DQ checks (latest gold_batch run) ==='
WITH latest_run AS (
    SELECT run_id
    FROM dq.pipeline_runs
    WHERE ingest_mode = 'gold_batch'
    ORDER BY started_at DESC
    LIMIT 1
)
SELECT
    r.rule_name,
    r.target_table,
    r.severity,
    r.failed_row_count,
    r.details
FROM dq.dq_check_results AS r
JOIN latest_run AS lr ON lr.run_id = r.run_id
WHERE r.passed = FALSE
ORDER BY r.severity ASC, r.target_table ASC, r.rule_name ASC;

\echo ''
\echo '=== 6d. Snapshot Registry (provenance) ==='
SELECT
    as_of_date,
    dataset_version,
    run_id,
    loaded_at,
    customer_rows,
    order_rows,
    product_rows,
    seller_rows,
    total_gmv_brl
FROM gold.snapshot_registry
ORDER BY as_of_date DESC
LIMIT 5;

\echo ''
\echo '=== 6e. agent_reader Role Guardrails ==='
SELECT
    rolname,
    rolconfig
FROM pg_roles
WHERE rolname = 'agent_reader';

\echo ''
\echo '=== 6f. Audit: Leftover staging.* tables (expected: 0 rows) ==='
SELECT
    table_schema,
    table_name,
    table_type
FROM information_schema.tables
WHERE table_schema = 'staging'
ORDER BY table_name ASC;

\echo ''
\echo '=== 6g. Audit: agent_reader SELECT privileges on Gold tables & views (expected: true) ==='
SELECT
    obj.object_name,
    (to_regclass(obj.object_name) IS NOT NULL) AS object_exists,
    has_table_privilege('agent_reader', to_regclass(obj.object_name), 'SELECT') AS can_select
FROM (
    VALUES
        ('gold.customer_signals'),
        ('gold.order_signals'),
        ('gold.product_signals'),
        ('gold.seller_signals'),
        ('gold.snapshot_registry'),
        ('gold.v_customer_actions'),
        ('gold.v_order_alerts'),
        ('gold.v_product_actions'),
        ('gold.v_seller_actions')
) AS obj(object_name)
ORDER BY obj.object_name ASC;

\echo ''
\echo '=== 6h. Audit: agent_reader USAGE on staging schema (expected: false) ==='
SELECT
    s.schema_name,
    (n.oid IS NOT NULL) AS schema_exists,
    COALESCE(has_schema_privilege('agent_reader', n.oid, 'USAGE'), FALSE) AS has_usage
FROM (VALUES ('staging')) AS s(schema_name)
LEFT JOIN pg_namespace AS n ON n.nspname = s.schema_name;

-- Hardening migration for Gold serving layer:
-- 1. Database-level resource and read-only guardrails on `agent_reader`.
-- 2. `gold.snapshot_registry` provenance table for atomic Gold snapshot loads.
-- Plain yoyo-compatible SQL: no semicolons inside single-quoted string literals.

ALTER ROLE agent_reader SET statement_timeout = '10s';
ALTER ROLE agent_reader SET idle_in_transaction_session_timeout = '30s';
ALTER ROLE agent_reader SET work_mem = '32MB';
ALTER ROLE agent_reader SET default_transaction_read_only = on;

CREATE TABLE IF NOT EXISTS gold.snapshot_registry (
    as_of_date DATE PRIMARY KEY,
    dataset_version TEXT NOT NULL,
    run_id TEXT NOT NULL,
    loaded_at TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'utc'),
    customer_rows INTEGER NOT NULL CHECK (customer_rows >= 0),
    order_rows INTEGER NOT NULL CHECK (order_rows >= 0),
    product_rows INTEGER NOT NULL CHECK (product_rows >= 0),
    seller_rows INTEGER NOT NULL CHECK (seller_rows >= 0),
    total_gmv_brl NUMERIC(14, 2) NOT NULL CHECK (total_gmv_brl >= 0)
);

COMMENT ON TABLE gold.snapshot_registry IS
    'Snapshot provenance registry keyed by as_of_date. Updated atomically inside the same PostgreSQL transaction that swaps the 4 Gold signal tables so readers and agents can verify snapshot lineage, row counts, and delivered GMV.';

COMMENT ON COLUMN gold.snapshot_registry.as_of_date IS
    'Snapshot cutoff date (DATE, PRIMARY KEY). Matches as_of_date across gold.customer_signals, gold.order_signals, gold.product_signals, and gold.seller_signals.';

COMMENT ON COLUMN gold.snapshot_registry.dataset_version IS
    'Dataset version label loaded for this snapshot (TEXT, NOT NULL, e.g. kaggle_v1).';

COMMENT ON COLUMN gold.snapshot_registry.run_id IS
    'Pipeline run identifier that produced and committed this Gold snapshot (TEXT, NOT NULL).';

COMMENT ON COLUMN gold.snapshot_registry.loaded_at IS
    'UTC timestamp when this snapshot was atomically committed into PostgreSQL (TIMESTAMP, NOT NULL).';

COMMENT ON COLUMN gold.snapshot_registry.customer_rows IS
    'Row count inserted into gold.customer_signals for this as_of_date (INTEGER, >= 0).';

COMMENT ON COLUMN gold.snapshot_registry.order_rows IS
    'Row count inserted into gold.order_signals for this as_of_date (INTEGER, >= 0).';

COMMENT ON COLUMN gold.snapshot_registry.product_rows IS
    'Row count inserted into gold.product_signals for this as_of_date (INTEGER, >= 0).';

COMMENT ON COLUMN gold.snapshot_registry.seller_rows IS
    'Row count inserted into gold.seller_signals for this as_of_date (INTEGER, >= 0).';

COMMENT ON COLUMN gold.snapshot_registry.total_gmv_brl IS
    'Total delivered GMV in BRL (NUMERIC(14,2), >= 0) summed from gold.customer_signals.monetary_total for this as_of_date. Excludes freight_value and is not profit.';

GRANT SELECT ON gold.snapshot_registry TO agent_reader;

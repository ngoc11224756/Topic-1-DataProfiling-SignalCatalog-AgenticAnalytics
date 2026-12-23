-- Create Data Quality & pipeline audit tables in the `dq` schema.
-- Matches helpers in `src/common/db.py` (start_pipeline_run, finish_pipeline_run, log_dq_check).

CREATE TABLE IF NOT EXISTS dq.pipeline_runs (
    run_id TEXT PRIMARY KEY,
    dataset_version TEXT NOT NULL,
    ingest_mode TEXT NOT NULL,
    as_of_date DATE NOT NULL,
    started_at TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'utc'),
    finished_at TIMESTAMP,
    status TEXT NOT NULL,
    orders_count INTEGER,
    customers_count INTEGER,
    notes TEXT
);

CREATE TABLE IF NOT EXISTS dq.dq_check_results (
    check_id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES dq.pipeline_runs(run_id) ON DELETE CASCADE,
    checked_at TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'utc'),
    rule_name TEXT NOT NULL,
    target_table TEXT NOT NULL,
    severity TEXT NOT NULL,
    passed BOOLEAN NOT NULL,
    failed_row_count INTEGER NOT NULL DEFAULT 0,
    details TEXT
);

CREATE INDEX IF NOT EXISTS idx_dq_check_results_run_id
    ON dq.dq_check_results (run_id);

CREATE INDEX IF NOT EXISTS idx_dq_check_results_table_rule
    ON dq.dq_check_results (target_table, rule_name);

GRANT SELECT ON dq.pipeline_runs, dq.dq_check_results TO agent_reader;

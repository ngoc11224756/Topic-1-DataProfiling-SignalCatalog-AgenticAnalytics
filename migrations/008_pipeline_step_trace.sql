-- Log và trace theo từng bước của pipeline, và số liệu tổng hợp của từng snapshot để so các tháng.
-- Yoyo-compatible: không đặt dấu chấm phẩy trong chuỗi nháy đơn.

CREATE TABLE IF NOT EXISTS dq.pipeline_steps (
    run_id TEXT NOT NULL REFERENCES dq.pipeline_runs(run_id) ON DELETE CASCADE,
    step_no INTEGER NOT NULL CHECK (step_no >= 1),
    phase TEXT NOT NULL CHECK (phase IN (
        'ingest', 'clean', 'read', 'compute', 'merge', 'load', 'export', 'compare'
    )),
    step_name TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    started_at TIMESTAMP NOT NULL,
    finished_at TIMESTAMP,
    duration_s NUMERIC(12, 3),
    rows_out BIGINT,
    error_cause TEXT CHECK (error_cause IN ('data', 'calculation', 'merge', 'database', 'storage')),
    error_type TEXT,
    error_message TEXT,
    error_trace TEXT,
    PRIMARY KEY (run_id, step_no)
);

CREATE INDEX IF NOT EXISTS idx_pipeline_steps_failed
    ON dq.pipeline_steps (started_at DESC) WHERE status = 'FAILED';

COMMENT ON TABLE dq.pipeline_steps IS
    'Mỗi dòng là một bước của một lần chạy. Bước FAILED cho biết lỗi nằm ở lúc tính, lúc gộp bảng hay lúc lưu database.';
COMMENT ON COLUMN dq.pipeline_steps.phase IS
    'ingest = nạp raw vào Bronze, clean = làm sạch thành Silver, read = kiểm tra đầu vào trước khi tính, compute = tính từng phần, merge = gộp thành bảng Gold, load = lưu PostgreSQL, export = ghi Parquet, compare = so với snapshot các tháng trước.';
COMMENT ON COLUMN dq.pipeline_steps.error_cause IS
    'data = dữ liệu đầu vào sai, calculation = tính sai, merge = gộp bảng sai, database = lưu PostgreSQL lỗi, storage = ghi hoặc đọc MinIO lỗi.';
COMMENT ON COLUMN dq.pipeline_steps.error_trace IS 'Traceback Python, tối đa 8000 ký tự cuối.';

ALTER TABLE dq.dq_check_results ADD COLUMN IF NOT EXISTS phase TEXT;
COMMENT ON COLUMN dq.dq_check_results.phase IS
    'Bước mà kiểm tra này thuộc về, cùng giá trị với dq.pipeline_steps.phase.';

CREATE TABLE IF NOT EXISTS dq.snapshot_metrics (
    dataset_version TEXT NOT NULL,
    as_of_date DATE NOT NULL,
    metric TEXT NOT NULL,
    label TEXT NOT NULL DEFAULT '',
    value DOUBLE PRECISION NOT NULL,
    run_id TEXT NOT NULL,
    PRIMARY KEY (dataset_version, as_of_date, metric, label)
);
COMMENT ON TABLE dq.snapshot_metrics IS
    'Số tổng hợp của mỗi snapshot Gold, dùng để cảnh báo khi một tháng khác thường so với các tháng trước.';
COMMENT ON COLUMN dq.snapshot_metrics.label IS
    'Tên nhãn khi số tổng hợp là tỷ lệ từng nhãn (ví dụ dormant), để trống khi chỉ có một số.';

GRANT SELECT ON dq.pipeline_steps, dq.snapshot_metrics TO agent_reader;

CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id TEXT PRIMARY KEY,
    dag_id TEXT NOT NULL,
    run_mode TEXT NOT NULL,
    manifest_sha256 TEXT,
    requested_business_date DATE,
    period_start DATE,
    period_end DATE,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    status TEXT NOT NULL DEFAULT 'RUNNING',
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS audit.pipeline_file_results (
    run_id TEXT NOT NULL
        REFERENCES audit.pipeline_runs(run_id),
    file_path TEXT NOT NULL,
    business_date DATE,
    sha256 TEXT NOT NULL,
    file_status TEXT NOT NULL,
    rows_in BIGINT NOT NULL DEFAULT 0,
    rows_loaded BIGINT NOT NULL DEFAULT 0,
    rows_quarantined BIGINT NOT NULL DEFAULT 0,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (run_id, file_path),

    CHECK (
        rows_in = rows_loaded + rows_quarantined
    )
);

CREATE TABLE IF NOT EXISTS audit.pipeline_quality_results (
    run_id TEXT NOT NULL
        REFERENCES audit.pipeline_runs(run_id),
    check_name TEXT NOT NULL,
    expected_value NUMERIC,
    actual_value NUMERIC,
    difference NUMERIC,
    check_status TEXT NOT NULL,
    is_blocking BOOLEAN NOT NULL DEFAULT TRUE,
    details TEXT,
    checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (run_id, check_name),

    CHECK (check_status IN ('PASS', 'FAIL', 'WARN'))
);

CREATE TABLE IF NOT EXISTS audit.pipeline_task_results (
    run_id TEXT NOT NULL
        REFERENCES audit.pipeline_runs(run_id),
    task_name TEXT NOT NULL,
    attempt_number INTEGER NOT NULL DEFAULT 1,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    duration_seconds NUMERIC(14, 3),
    status TEXT NOT NULL,
    error_message TEXT,

    PRIMARY KEY (run_id, task_name, attempt_number)
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_status
    ON audit.pipeline_runs(status, started_at);

CREATE INDEX IF NOT EXISTS idx_pipeline_files_date
    ON audit.pipeline_file_results(business_date);

CREATE INDEX IF NOT EXISTS idx_pipeline_quality_status
    ON audit.pipeline_quality_results(check_status);

REVOKE ALL ON SCHEMA audit FROM bi_reader;
REVOKE ALL ON ALL TABLES IN SCHEMA audit FROM bi_reader;
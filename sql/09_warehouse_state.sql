
CREATE TABLE IF NOT EXISTS audit.warehouse_state (
    state_id INTEGER PRIMARY KEY CHECK (state_id = 1),
    staging_fingerprint TEXT,
    last_successful_run_id TEXT,
    refreshed_at TIMESTAMPTZ,
    needs_rebuild BOOLEAN NOT NULL DEFAULT TRUE
);

INSERT INTO audit.warehouse_state (
    state_id,
    needs_rebuild
)
VALUES (1, TRUE)
ON CONFLICT (state_id) DO NOTHING;

REVOKE ALL ON audit.warehouse_state
FROM PUBLIC, bi_reader;

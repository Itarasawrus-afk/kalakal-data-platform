-- Parser version tracking
ALTER TABLE raw.file_manifest
ADD COLUMN IF NOT EXISTS parser_version INTEGER NOT NULL DEFAULT 1;

-- Indexes for efficient source-file reprocessing
CREATE INDEX IF NOT EXISTS idx_stg_pos_file
ON staging.pos_sales (source_file);

CREATE INDEX IF NOT EXISTS idx_stg_orders_file
ON staging.online_orders (source_file);

CREATE INDEX IF NOT EXISTS idx_stg_order_items_file
ON staging.online_order_items (source_file);

CREATE INDEX IF NOT EXISTS idx_quarantine_file
ON raw.quarantine (source_file);
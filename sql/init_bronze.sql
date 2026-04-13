-- Create medallion schemas
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- Bronze raw ingestion table
CREATE TABLE IF NOT EXISTS bronze.raw_trades (
    id          BIGSERIAL PRIMARY KEY,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    raw_payload JSONB       NOT NULL
);

-- Index to speed up dbt incremental queries filtering on received_at
CREATE INDEX IF NOT EXISTS raw_trades_received_at_idx
    ON bronze.raw_trades (received_at DESC);

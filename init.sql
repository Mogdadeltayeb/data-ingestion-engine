CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS ingestion_jobs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    filename VARCHAR(255) NOT NULL,
    status VARCHAR(30) DEFAULT 'PENDING',
    total_rows INT DEFAULT 0,
    valid_rows INT DEFAULT 0,
    invalid_rows INT DEFAULT 0,
    duration_ms INT,
    peak_memory_mb NUMERIC(10, 2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS ingestion_errors (
    id BIGSERIAL PRIMARY KEY,
    job_id UUID REFERENCES ingestion_jobs(id) ON DELETE CASCADE,
    row_number INT NOT NULL,
    raw_data JSONB,
    error_details JSONB NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS records (
    id BIGSERIAL PRIMARY KEY,
    job_id UUID REFERENCES ingestion_jobs(id),
    external_id VARCHAR(100),
    full_name VARCHAR(255) NOT NULL,
    email VARCHAR(255) NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    transaction_date DATE NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_ingestion_errors_job_id ON ingestion_errors(job_id);
CREATE INDEX IF NOT EXISTS idx_records_job_id ON records(job_id);

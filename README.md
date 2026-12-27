# Data Ingestion Engine

High-throughput CSV data ingestion API built with Node.js, TypeScript, Express, Zod, and PostgreSQL. Designed to process large datasets with constant memory usage using Node.js streams and PostgreSQL `COPY FROM STDIN`.

## Architecture

Pipeline flow:
`fs.createReadStream` -> `csv-parser` -> `Transform` (Zod validation + batching) -> `pg-copy-streams` (`COPY FROM STDIN`)

- **Asynchronous Processing**: `POST /api/v1/ingest` persists the job record and returns `202 Accepted` immediately with a `jobId`.
- **Stream-Based Backpressure**: Rows are validated and flushed in configurable batches (`BATCH_SIZE`, default `2500`) to avoid loading entire files into memory.
- **Fault Isolation**: Invalid rows are captured in `ingestion_errors` as `JSONB` payloads with row numbers and field-level Zod validation errors without halting valid inserts.

## Database Schema

- **`ingestion_jobs`**: Tracks job lifecycle (`PENDING`, `PROCESSING`, `COMPLETED`, `FAILED`), row counts, execution duration (`duration_ms`), and peak RSS memory (`peak_memory_mb`).
- **`records`**: Stores validated records inserted in bulk via `pg-copy-streams`.
- **`ingestion_errors`**: Stores rejected rows with `row_number`, `raw_data`, and `error_details`.

## Benchmark Results

Tested locally on Ubuntu with Dockerized PostgreSQL 16 (`BATCH_SIZE=2500`):

| Metric | Value |
| :--- | :--- |
| Total Rows | 100,000 |
| Valid Rows | 98,000 |
| Invalid Rows (Isolated) | 2,000 |
| Duration | 8,897 ms (~8.9 s) |
| Throughput | ~11,240 rows/sec |
| Peak Memory (RSS) | 167.33 MB |

## API Endpoints

- `GET /health` — Health check (verifies PostgreSQL connectivity).
- `POST /api/v1/ingest` — Upload a CSV file (`multipart/form-data`, field name `file`). Returns `202 Accepted` with `{ jobId, status }`.
- `GET /api/v1/jobs/:jobId` — Retrieve job status and performance metrics.
- `GET /api/v1/jobs/:jobId/errors?limit=100` — Retrieve paginated validation errors for a job.

## Tech Stack

- Node.js & TypeScript
- Express & Multer
- Zod (row-level schema validation)
- PostgreSQL 16 (Docker) & `pg-copy-streams`
- Pino (structured JSON logging)

import fs from 'node:fs';
import { Transform, Writable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import csvParser from 'csv-parser';
import { Pool } from 'pg';
import { from as copyFrom } from 'pg-copy-streams';
import { RecordRowSchema, ValidatedRecordRow } from './validators/row.schema';

export interface PipelineOptions {
  jobId: string;
  filePath: string;
  batchSize: number;
  pool: Pool;
}

function escapeCsvField(value: string | number | undefined): string {
  if (value === undefined || value === null) return '';
  const str = String(value);
  if (/[",\n\r]/.test(str)) {
    return `"${str.replace(/"/g, '""')}"`;
  }
  return str;
}

export async function runCsvIngestionPipeline(options: PipelineOptions): Promise<void> {
  const { jobId, filePath, batchSize, pool } = options;
  const startTime = Date.now();

  let totalRows = 0;
  let validRows = 0;
  let invalidRows = 0;
  let peakMemoryMb = 0;

  const updatePeakMemory = () => {
    const rssMb = process.memoryUsage().rss / (1024 * 1024);
    if (rssMb > peakMemoryMb) peakMemoryMb = rssMb;
  };

  await pool.query(`UPDATE ingestion_jobs SET status = 'PROCESSING' WHERE id = $1`, [jobId]);

  let validBatch: ValidatedRecordRow[] = [];
  let errorBatch: Array<{
    jobId: string;
    rowNumber: number;
    rawData: Record<string, unknown>;
    errorDetails: unknown;
  }> = [];

  const flushValidBatch = async (rows: ValidatedRecordRow[]) => {
    if (rows.length === 0) return;

    const client = await pool.connect();
    try {
      const copyStream = client.query(
        copyFrom(
          `COPY records (job_id, external_id, full_name, email, amount, transaction_date) FROM STDIN WITH (FORMAT csv)`
        )
      );

      const csvLines =
        rows
          .map((r) =>
            [
              escapeCsvField(jobId),
              escapeCsvField(r.external_id || ''),
              escapeCsvField(r.full_name),
              escapeCsvField(r.email),
              escapeCsvField(r.amount),
              escapeCsvField(r.transaction_date),
            ].join(',')
          )
          .join('\n') + '\n';

      await new Promise<void>((resolve, reject) => {
        copyStream.on('finish', resolve);
        copyStream.on('error', reject);
        copyStream.write(csvLines);
        copyStream.end();
      });
    } finally {
      client.release();
    }
  };

  const flushErrorBatch = async (
    errors: Array<{
      jobId: string;
      rowNumber: number;
      rawData: Record<string, unknown>;
      errorDetails: unknown;
    }>
  ) => {
    if (errors.length === 0) return;

    const values: unknown[] = [];
    const placeholders = errors.map((err, idx) => {
      const base = idx * 4;
      values.push(err.jobId, err.rowNumber, JSON.stringify(err.rawData), JSON.stringify(err.errorDetails));
      return `($${base + 1}, $${base + 2}, $${base + 3}::jsonb, $${base + 4}::jsonb)`;
    });

    await pool.query(
      `INSERT INTO ingestion_errors (job_id, row_number, raw_data, error_details) VALUES ${placeholders.join(', ')}`,
      values
    );
  };

  try {
    const readStream = fs.createReadStream(filePath);
    const parserStream = csvParser({ mapHeaders: ({ header }) => header.trim().toLowerCase() });

    const validationTransform = new Transform({
      objectMode: true,
      async transform(row: Record<string, unknown>, _encoding, callback) {
        totalRows += 1;
        updatePeakMemory();

        const parsed = RecordRowSchema.safeParse(row);
        if (!parsed.success) {
          invalidRows += 1;
          errorBatch.push({
            jobId,
            rowNumber: totalRows + 1,
            rawData: row,
            errorDetails: parsed.error.flatten().fieldErrors,
          });

          if (errorBatch.length >= batchSize) {
            const chunk = errorBatch;
            errorBatch = [];
            try {
              await flushErrorBatch(chunk);
            } catch (err) {
              return callback(err as Error);
            }
          }
          return callback();
        }

        validRows += 1;
        validBatch.push(parsed.data);

        if (validBatch.length >= batchSize) {
          const chunk = validBatch;
          validBatch = [];
          try {
            await flushValidBatch(chunk);
          } catch (err) {
            return callback(err as Error);
          }
        }
        return callback();
      },
    });

    const sinkStream = new Writable({
      objectMode: true,
      write(_chunk, _encoding, callback) {
        callback();
      },
    });

    await pipeline(readStream, parserStream, validationTransform, sinkStream);

    await flushValidBatch(validBatch);
    await flushErrorBatch(errorBatch);
    updatePeakMemory();

    const durationMs = Date.now() - startTime;
    await pool.query(
      `UPDATE ingestion_jobs
       SET status = 'COMPLETED',
           total_rows = $2,
           valid_rows = $3,
           invalid_rows = $4,
           duration_ms = $5,
           peak_memory_mb = $6,
           completed_at = NOW()
       WHERE id = $1`,
      [jobId, totalRows, validRows, invalidRows, durationMs, Number(peakMemoryMb.toFixed(2))]
    );
  } catch (error) {
    const durationMs = Date.now() - startTime;
    await pool.query(
      `UPDATE ingestion_jobs
       SET status = 'FAILED',
           total_rows = $2,
           valid_rows = $3,
           invalid_rows = $4,
           duration_ms = $5,
           completed_at = NOW()
       WHERE id = $1`,
      [jobId, totalRows, validRows, invalidRows, durationMs]
    );
    throw error;
  } finally {
    fs.promises.unlink(filePath).catch(() => {});
  }
}

import express from 'express';
import multer from 'multer';
import path from 'node:path';
import pino from 'pino';
import { pool } from './config/db';
import { runCsvIngestionPipeline } from './modules/ingestion/pipeline.service';

export const logger = pino({ level: 'info' }).child({ service: 'ingestion-api' });

const uploadDir = path.resolve(process.env.UPLOAD_DIR || './uploads');
const upload = multer({
  dest: uploadDir,
  limits: { fileSize: 500 * 1024 * 1024 },
});

export const app = express();
app.use(express.json());

app.get('/health', async (_req, res) => {
  await pool.query('SELECT 1');
  res.json({ status: 'ok' });
});

app.post('/api/v1/ingest', upload.single('file'), async (req, res) => {
  if (!req.file) {
    return res.status(400).json({ error: 'file field (CSV) is required' });
  }

  const jobResult = await pool.query<{ id: string }>(
    `INSERT INTO ingestion_jobs (filename, status) VALUES ($1, 'PENDING') RETURNING id`,
    [req.file.originalname]
  );
  const jobId = jobResult.rows[0].id;
  const batchSize = Number(process.env.BATCH_SIZE || 2500);
  const filePath = req.file.path;

  res.status(202).json({ jobId, status: 'PENDING' });

  runCsvIngestionPipeline({ jobId, filePath, batchSize, pool }).catch((err) => {
    logger.error({ err, jobId }, 'Ingestion pipeline failed');
  });
});

app.get('/api/v1/jobs/:jobId', async (req, res) => {
  const { jobId } = req.params;
  const result = await pool.query(`SELECT * FROM ingestion_jobs WHERE id = $1`, [jobId]);
  if (result.rowCount === 0) {
    return res.status(404).json({ error: 'job not found' });
  }
  res.json(result.rows[0]);
});

app.get('/api/v1/jobs/:jobId/errors', async (req, res) => {
  const { jobId } = req.params;
  const limit = Math.min(Number(req.query.limit || 100), 1000);
  const result = await pool.query(
    `SELECT row_number, raw_data, error_details, created_at
     FROM ingestion_errors
     WHERE job_id = $1
     ORDER BY row_number ASC
     LIMIT $2`,
    [jobId, limit]
  );
  res.json({ jobId, count: result.rowCount, errors: result.rows });
});

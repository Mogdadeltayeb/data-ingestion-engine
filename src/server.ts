import dotenv from 'dotenv';
import { app, logger } from './app';
import { pool } from './config/db';

dotenv.config();

const port = Number(process.env.PORT || 4000);

const server = app.listen(port, () => {
  logger.info(`Data Ingestion Engine listening on http://localhost:${port}`);
});

async function shutdown(signal: string) {
  logger.info({ signal }, 'Shutting down gracefully...');
  server.close(async () => {
    await pool.end();
    process.exit(0);
  });
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

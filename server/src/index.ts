import path from 'node:path';
import cors from 'cors';
import dotenv from 'dotenv';
import express from 'express';
import { pool } from './db/index.js';
import { connectKafkaProducer, disconnectKafkaProducer } from './db/kafka.js';
import { redis } from './db/redis.js';
import { errorHandler } from './middlewares/errorHandler.js';
import alertRoutes from './routes/alert.routes.js';

dotenv.config({ path: path.resolve(process.cwd(), '../.env') });
dotenv.config();

const PORT = Number(process.env.PORT ?? 3001);

const app = express();

app.use(cors());
app.use(express.json());

app.get('/health', async (_req, res) => {
  try {
    await redis.ping();
    res.json({
      status: 'ok',
      service: 'fleet-disruption-server',
      timestamp: new Date().toISOString(),
    });
  } catch (error) {
    res.status(503).json({
      status: 'degraded',
      error: error instanceof Error ? error.message : 'Health check failed',
    });
  }
});

app.use('/api/alerts', alertRoutes);
app.use(errorHandler);

async function start(): Promise<void> {
  await redis.ping();
  await connectKafkaProducer();

  const server = app.listen(PORT, () => {
    console.log(`[server] Listening on http://localhost:${PORT}`);
  });

  let isShuttingDown = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (isShuttingDown) {
      return;
    }
    isShuttingDown = true;
    console.log(`\n[server] Received ${signal}. Shutting down cleanly...`);
    server.close(async () => {
      await disconnectKafkaProducer().catch((err) =>
        console.error('[server] Kafka disconnect error:', err),
      );
      await redis.quit().catch((err) => console.error('[server] Redis quit error:', err));
      await pool.end().catch((err) => console.error('[server] Postgres pool end error:', err));
      process.exit(0);
    });
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

start().catch((error) => {
  console.error('[server] Fatal startup error:', error);
  process.exit(1);
});

import { Pool } from 'pg';
import Redis from 'ioredis';
import { loadWorkerConfig } from './config';
import { WorkerConsumer } from './consumer';

async function waitForDependencies(
  pool: Pool,
  redis: Redis,
  maxAttempts = 20
): Promise<void> {
  for (let i = 1; i <= maxAttempts; i++) {
    try {
      await Promise.all([
        pool.query('SELECT 1 FROM jobs LIMIT 1'),
        redis.ping(),
      ]);
      return;
    } catch {
      if (i === maxAttempts) {
        throw new Error('Timed out waiting for Postgres jobs table and Redis');
      }
      await new Promise((resolve) => setTimeout(resolve, 1500));
    }
  }
}

async function main(): Promise<void> {
  const config = loadWorkerConfig();
  const pool = new Pool({
    connectionString: config.databaseUrl,
    max: config.pgPoolMax,
  });
  const redis = new Redis(config.redisUrl, {
    maxRetriesPerRequest: 3,
    enableReadyCheck: true,
  });

  await waitForDependencies(pool, redis);

  const consumer = new WorkerConsumer(pool, redis, config);
  consumer.start();
  console.log(
    `[worker:${config.workerId}] started (concurrency=${config.concurrency})`
  );

  const shutdown = async (signal: string) => {
    console.log(`[worker:${config.workerId}] received ${signal}, draining...`);
    await consumer.stop();
    redis.disconnect();
    await pool.end();
    process.exit(0);
  };

  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));
}

main().catch((err) => {
  console.error('Fatal worker error:', err);
  process.exit(1);
});

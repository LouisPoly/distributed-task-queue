import { loadConfig } from './config';
import { createPgPool, ensureSchema } from './db/pool';
import { createRedisClient } from './redis/client';
import { buildApp } from './app';

async function main(): Promise<void> {
  const config = loadConfig();
  const db = createPgPool(config.databaseUrl, config.pgPoolMax);
  const redis = createRedisClient(config.redisUrl);
  const subscriber = createRedisClient(config.redisUrl);

  await ensureSchema(db);

  const { app, telemetryHub } = await buildApp({
    db,
    redis,
    rateLimitMax: config.rateLimitMax,
    rateLimitWindowSec: config.rateLimitWindowSec,
    metricsIntervalMs: config.metricsIntervalMs,
    enableLogger: true,
  });

  await telemetryHub.attachSubscriber(subscriber);
  telemetryHub.startMetricsLoop();

  const shutdown = async (signal: string) => {
    app.log.info({ signal }, 'Shutting down API gateway');
    await telemetryHub.stop();
    await app.close();
    redis.disconnect();
    await db.end();
    process.exit(0);
  };

  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));

  await app.listen({ port: config.port, host: config.host });
}

main().catch((err) => {
  console.error('Fatal API startup error:', err);
  process.exit(1);
});

export interface ApiConfig {
  port: number;
  host: string;
  databaseUrl: string;
  redisUrl: string;
  pgPoolMax: number;
  rateLimitMax: number;
  rateLimitWindowSec: number;
  metricsIntervalMs: number;
}

export function loadConfig(): ApiConfig {
  return {
    port: Number(process.env.PORT ?? 3000),
    host: process.env.HOST ?? '0.0.0.0',
    databaseUrl:
      process.env.DATABASE_URL ??
      'postgres://postgres:postgres@localhost:5432/taskqueue',
    redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6379',
    pgPoolMax: Number(process.env.PG_POOL_MAX ?? 20),
    rateLimitMax: Number(process.env.RATE_LIMIT_MAX ?? 200),
    rateLimitWindowSec: Number(process.env.RATE_LIMIT_WINDOW_SEC ?? 10),
    metricsIntervalMs: Number(process.env.METRICS_INTERVAL_MS ?? 500),
  };
}

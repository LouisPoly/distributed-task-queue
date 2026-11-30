import os from 'node:os';
import crypto from 'node:crypto';

export interface WorkerConfig {
  workerId: string;
  databaseUrl: string;
  redisUrl: string;
  pgPoolMax: number;
  concurrency: number;
  jobTimeoutMs: number;
  lockLeaseMs: number;
  heartbeatTtlSec: number;
  baseRetryDelayMs: number;
  maxRetryDelayMs: number;
}

export function loadWorkerConfig(): WorkerConfig {
  return {
    workerId:
      process.env.WORKER_ID ??
      `${os.hostname()}-${crypto.randomUUID().slice(0, 6)}`,
    databaseUrl:
      process.env.DATABASE_URL ??
      'postgres://postgres:postgres@localhost:5432/taskqueue',
    redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6379',
    pgPoolMax: Number(process.env.PG_POOL_MAX ?? 15),
    concurrency: Number(process.env.WORKER_CONCURRENCY ?? 4),
    jobTimeoutMs: Number(process.env.JOB_TIMEOUT_MS ?? 30_000),
    lockLeaseMs: Number(process.env.LOCK_LEASE_MS ?? 10_000),
    heartbeatTtlSec: Number(process.env.HEARTBEAT_TTL_SEC ?? 5),
    baseRetryDelayMs: Number(process.env.BASE_RETRY_DELAY_MS ?? 250),
    maxRetryDelayMs: Number(process.env.MAX_RETRY_DELAY_MS ?? 10_000),
  };
}

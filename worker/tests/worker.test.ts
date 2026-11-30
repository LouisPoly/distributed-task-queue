import crypto from 'node:crypto';
import { describe, it, expect, beforeEach } from 'vitest';
import { WorkerConsumer } from '../src/consumer';
import { acquireJobLock, releaseJobLock } from '../src/lock';
import { computeBackoffDelayMs } from '../src/retry';
import type { WorkerConfig } from '../src/config';
import type { JobRow, QueryResult, WorkerDb, WorkerRedis } from '../src/types';

class FakeWorkerDb implements WorkerDb {
  jobs = new Map<string, JobRow>();
  dlqRows: Array<Record<string, unknown>> = [];

  async query<T = Record<string, unknown>>(
    text: string,
    params: unknown[] = []
  ): Promise<QueryResult<T>> {
    const sql = text.replace(/\s+/g, ' ').trim();
    const id = String(params[0] ?? '');

    if (sql.startsWith('SELECT * FROM jobs WHERE id = $1')) {
      const job = this.jobs.get(id);
      return { rows: job ? [job as unknown as T] : [], rowCount: job ? 1 : 0 };
    }

    if (sql.startsWith("UPDATE jobs SET status = 'ACTIVE'")) {
      const job = this.jobs.get(id);
      if (job) job.status = 'ACTIVE';
      return { rows: [], rowCount: job ? 1 : 0 };
    }

    if (sql.startsWith("UPDATE jobs SET status = 'COMPLETED'")) {
      const job = this.jobs.get(id);
      if (job) job.status = 'COMPLETED';
      return { rows: [], rowCount: job ? 1 : 0 };
    }

    if (sql.startsWith("UPDATE jobs SET status = 'FAILED'")) {
      const job = this.jobs.get(id);
      if (job) {
        job.status = 'FAILED';
        job.retry_count = Number(params[1]);
        job.last_error = String(params[2]);
      }
      return { rows: [], rowCount: job ? 1 : 0 };
    }

    if (sql.startsWith("UPDATE jobs SET status = 'DEAD_LETTER'")) {
      const job = this.jobs.get(id);
      if (job) {
        job.status = 'DEAD_LETTER';
        job.last_error = String(params[1]);
      }
      return { rows: [], rowCount: job ? 1 : 0 };
    }

    if (sql.startsWith("UPDATE jobs SET status = 'PENDING'")) {
      const job = this.jobs.get(id);
      if (job) job.status = 'PENDING';
      return { rows: [], rowCount: job ? 1 : 0 };
    }

    if (sql.startsWith('INSERT INTO dead_letter_queue')) {
      this.dlqRows.push({
        job_id: params[0],
        error_message: params[4],
        retry_count: params[6],
      });
      return { rows: [], rowCount: 1 };
    }

    throw new Error(`Unhandled SQL in worker test: ${sql}`);
  }
}

class FakeWorkerRedis implements WorkerRedis {
  kv = new Map<string, string>();
  lists = new Map<string, string[]>();
  zsets = new Map<string, Map<string, number>>();
  published: Array<{ channel: string; message: string }> = [];

  async set(
    key: string,
    value: string,
    ...args: (string | number)[]
  ): Promise<'OK' | null> {
    if (args.includes('NX') && this.kv.has(key)) {
      return null;
    }
    this.kv.set(key, value);
    return 'OK';
  }

  async get(key: string): Promise<string | null> {
    return this.kv.get(key) ?? null;
  }

  async del(...keys: string[]): Promise<number> {
    let count = 0;
    for (const k of keys) {
      if (this.kv.delete(k)) count += 1;
    }
    return count;
  }

  async eval(
    _script: string,
    _numkeys: number,
    ...args: (string | number)[]
  ): Promise<unknown> {
    const key = String(args[0]);
    const owner = String(args[1]);
    if (this.kv.get(key) === owner) {
      this.kv.delete(key);
      return 1;
    }
    return 0;
  }

  async rpoplpush(source: string, destination: string): Promise<string | null> {
    const src = this.lists.get(source) ?? [];
    const item = src.pop() ?? null;
    this.lists.set(source, src);
    if (item !== null) {
      const dst = this.lists.get(destination) ?? [];
      dst.unshift(item);
      this.lists.set(destination, dst);
    }
    return item;
  }

  async brpoplpush(
    source: string,
    destination: string,
    _timeout: number
  ): Promise<string | null> {
    return this.rpoplpush(source, destination);
  }

  async lrem(key: string, _count: number, element: string): Promise<number> {
    const list = this.lists.get(key) ?? [];
    const idx = list.indexOf(element);
    if (idx === -1) return 0;
    list.splice(idx, 1);
    this.lists.set(key, list);
    return 1;
  }

  async lrange(key: string, start: number, stop: number): Promise<string[]> {
    const list = this.lists.get(key) ?? [];
    return list.slice(start, stop + 1);
  }

  async lpush(key: string, ...elements: string[]): Promise<number> {
    const list = this.lists.get(key) ?? [];
    for (const el of elements) list.unshift(el);
    this.lists.set(key, list);
    return list.length;
  }

  async zadd(key: string, score: number, member: string): Promise<number> {
    const zset = this.zsets.get(key) ?? new Map<string, number>();
    zset.set(member, score);
    this.zsets.set(key, zset);
    return 1;
  }

  async zrangebyscore(
    key: string,
    _min: number | string,
    max: number | string
  ): Promise<string[]> {
    const zset = this.zsets.get(key) ?? new Map<string, number>();
    const maxScore = Number(max);
    return [...zset.entries()]
      .filter(([, score]) => score <= maxScore)
      .map(([member]) => member);
  }

  async zrem(key: string, ...members: string[]): Promise<number> {
    const zset = this.zsets.get(key) ?? new Map<string, number>();
    let count = 0;
    for (const m of members) {
      if (zset.delete(m)) count += 1;
    }
    return count;
  }

  async keys(pattern: string): Promise<string[]> {
    const prefix = pattern.split('*')[0];
    const suffix = pattern.split('*').pop() ?? '';
    return [...this.kv.keys()].filter(
      (k) => k.startsWith(prefix) && k.endsWith(suffix)
    );
  }

  async hset(): Promise<number> {
    return 1;
  }

  async publish(channel: string, message: string): Promise<number> {
    this.published.push({ channel, message });
    return 1;
  }
}

describe('Distributed Worker Engine', () => {
  let db: FakeWorkerDb;
  let redis: FakeWorkerRedis;
  const config: WorkerConfig = {
    workerId: 'worker-test-1',
    databaseUrl: '',
    redisUrl: '',
    pgPoolMax: 5,
    concurrency: 1,
    jobTimeoutMs: 2000,
    lockLeaseMs: 5000,
    heartbeatTtlSec: 5,
    baseRetryDelayMs: 100,
    maxRetryDelayMs: 1000,
  };

  beforeEach(() => {
    db = new FakeWorkerDb();
    redis = new FakeWorkerRedis();
  });

  it('computes bounded exponential backoff with full jitter', () => {
    const min = computeBackoffDelayMs(3, 250, 10_000, () => 0);
    const mid = computeBackoffDelayMs(3, 250, 10_000, () => 0.5);
    const capped = computeBackoffDelayMs(10, 250, 5_000, () => 0.99);

    expect(min).toBe(10);
    expect(mid).toBe(1000); // 0.5 * 250 * 2^3
    expect(capped).toBeLessThanOrEqual(5_000);
  });

  it('enforces distributed lock ownership', async () => {
    const jobId = crypto.randomUUID();
    expect(await acquireJobLock(redis, jobId, 'worker-a', 5000)).toBe(true);
    expect(await acquireJobLock(redis, jobId, 'worker-b', 5000)).toBe(false);
    expect(await releaseJobLock(redis, jobId, 'worker-b')).toBe(false);
    expect(await releaseJobLock(redis, jobId, 'worker-a')).toBe(true);
    expect(await acquireJobLock(redis, jobId, 'worker-b', 5000)).toBe(true);
  });

  it('processes high-priority jobs before default jobs and completes them', async () => {
    const lowId = crypto.randomUUID();
    const highId = crypto.randomUUID();

    db.jobs.set(lowId, {
      id: lowId,
      idempotency_key: 'k-low',
      queue_name: 'default',
      job_type: 'compute',
      payload: { iterations: 100, durationMs: 5 },
      status: 'PENDING',
      priority: 0,
      retry_count: 0,
      max_retries: 3,
      last_error: null,
      created_at: new Date().toISOString(),
    });
    db.jobs.set(highId, {
      id: highId,
      idempotency_key: 'k-high',
      queue_name: 'high',
      job_type: 'report',
      payload: { iterations: 200, durationMs: 5 },
      status: 'PENDING',
      priority: 10,
      retry_count: 0,
      max_retries: 3,
      last_error: null,
      created_at: new Date().toISOString(),
    });

    await redis.lpush('queue:default', lowId);
    await redis.lpush('queue:high', highId);

    const consumer = new WorkerConsumer(db, redis, config);
    const first = await consumer.claimNextJobId(false);
    expect(first).toBe(highId);

    const outcome = await consumer.processJobById(highId);
    expect(outcome).toBe('completed');
    expect(db.jobs.get(highId)?.status).toBe('COMPLETED');
  });

  it('retries failed jobs with delayed ZSET and moves poison pills to DLQ', async () => {
    const jobId = crypto.randomUUID();
    db.jobs.set(jobId, {
      id: jobId,
      idempotency_key: 'k-fail',
      queue_name: 'default',
      job_type: 'webhook',
      payload: { simulateFailure: true },
      status: 'PENDING',
      priority: 0,
      retry_count: 0,
      max_retries: 1,
      last_error: null,
      created_at: new Date().toISOString(),
    });

    const consumer = new WorkerConsumer(db, redis, config);

    // Attempt 1 -> scheduled for retry
    expect(await consumer.processJobById(jobId)).toBe('retried');
    expect(db.jobs.get(jobId)?.status).toBe('FAILED');
    expect(db.jobs.get(jobId)?.retry_count).toBe(1);

    // Promote due delayed job
    const promoted = await consumer.promoteDelayedJobs(Date.now() + 20_000);
    expect(promoted).toBe(1);
    expect(db.jobs.get(jobId)?.status).toBe('PENDING');

    // Attempt 2 -> exceeds max_retries (1), routed to DLQ
    expect(await consumer.processJobById(jobId)).toBe('dlq');
    expect(db.jobs.get(jobId)?.status).toBe('DEAD_LETTER');
    expect(db.dlqRows).toHaveLength(1);
  });

  it('reclaims orphaned active jobs when worker heartbeat expires', async () => {
    const jobId = crypto.randomUUID();
    db.jobs.set(jobId, {
      id: jobId,
      idempotency_key: 'k-orphan',
      queue_name: 'default',
      job_type: 'compute',
      payload: {},
      status: 'ACTIVE',
      priority: 0,
      retry_count: 0,
      max_retries: 3,
      last_error: null,
      created_at: new Date().toISOString(),
    });

    await redis.lpush('active_processing', jobId);
    const consumer = new WorkerConsumer(db, redis, config);
    const reclaimed = await consumer.reclaimOrphanedJobs();

    expect(reclaimed).toBe(1);
    expect(db.jobs.get(jobId)?.status).toBe('PENDING');
    expect((await redis.lrange('queue:default', 0, 5))).toContain(jobId);
  });
});

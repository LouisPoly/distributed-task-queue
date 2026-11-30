import crypto from 'node:crypto';
import { describe, it, expect, beforeEach } from 'vitest';
import { buildApp } from '../src/app';
import type {
  DbPool,
  DlqRecord,
  JobRecord,
  QueryResult,
  RedisClient,
} from '../src/types';

class InMemoryDb implements DbPool {
  jobs: JobRecord[] = [];
  dlq: DlqRecord[] = [];

  async query<T = Record<string, unknown>>(
    text: string,
    params: unknown[] = []
  ): Promise<QueryResult<T>> {
    const sql = text.replace(/\s+/g, ' ').trim();

    if (sql === 'SELECT 1') {
      return { rows: [{ '?column?': 1 } as unknown as T], rowCount: 1 };
    }

    if (sql.startsWith('INSERT INTO jobs')) {
      const [idempotencyKey, queueName, jobType, payloadStr, priority, maxRetries] =
        params as [string, string, string, string, number, number];
      const existing = this.jobs.find((j) => j.idempotency_key === idempotencyKey);
      if (existing) {
        return { rows: [], rowCount: 0 };
      }
      const now = new Date().toISOString();
      const job: JobRecord = {
        id: crypto.randomUUID(),
        idempotency_key: idempotencyKey,
        queue_name: queueName,
        job_type: jobType,
        payload: JSON.parse(payloadStr) as Record<string, unknown>,
        status: 'PENDING',
        priority,
        retry_count: 0,
        max_retries: maxRetries,
        last_error: null,
        result: null,
        worker_id: null,
        started_at: null,
        completed_at: null,
        latency_ms: null,
        created_at: now,
        updated_at: now,
      };
      this.jobs.push(job);
      return { rows: [job as unknown as T], rowCount: 1 };
    }

    if (sql.startsWith('SELECT * FROM jobs WHERE idempotency_key = $1')) {
      const row = this.jobs.find((j) => j.idempotency_key === params[0]);
      return { rows: row ? [row as unknown as T] : [], rowCount: row ? 1 : 0 };
    }

    if (sql.startsWith('SELECT * FROM jobs WHERE id = $1')) {
      const row = this.jobs.find((j) => j.id === params[0]);
      return { rows: row ? [row as unknown as T] : [], rowCount: row ? 1 : 0 };
    }

    if (sql.startsWith('SELECT * FROM jobs WHERE status = $1')) {
      const [status, limit] = params as [string, number];
      const rows = this.jobs
        .filter((j) => j.status === status)
        .slice(0, limit);
      return { rows: rows as unknown as T[], rowCount: rows.length };
    }

    if (sql.startsWith('SELECT * FROM jobs ORDER BY created_at DESC')) {
      const limit = params[0] as number;
      const rows = [...this.jobs].reverse().slice(0, limit);
      return { rows: rows as unknown as T[], rowCount: rows.length };
    }

    if (sql.startsWith('SELECT * FROM dead_letter_queue WHERE id = $1')) {
      const entry = this.dlq.find((d) => d.id === params[0]);
      return {
        rows: entry ? [entry as unknown as T] : [],
        rowCount: entry ? 1 : 0,
      };
    }

    if (sql.startsWith('SELECT * FROM dead_letter_queue')) {
      const limit = params[0] as number;
      const includeReplayed = !sql.includes('WHERE replayed = FALSE');
      const rows = this.dlq
        .filter((d) => includeReplayed || !d.replayed)
        .slice(0, limit);
      return { rows: rows as unknown as T[], rowCount: rows.length };
    }

    if (sql.startsWith('UPDATE jobs SET status =')) {
      const job = this.jobs.find((j) => j.id === params[0]);
      if (!job) return { rows: [], rowCount: 0 };
      job.status = 'PENDING';
      job.retry_count = 0;
      job.last_error = null;
      delete job.payload.simulateFailure;
      job.updated_at = new Date().toISOString();
      return { rows: [job as unknown as T], rowCount: 1 };
    }

    if (sql.startsWith('UPDATE dead_letter_queue SET replayed = TRUE')) {
      const entry = this.dlq.find((d) => d.id === params[0]);
      if (entry) {
        entry.replayed = true;
        entry.replayed_at = new Date().toISOString();
      }
      return { rows: [], rowCount: entry ? 1 : 0 };
    }

    if (sql.startsWith('SELECT status, COUNT')) {
      const counts = new Map<string, number>();
      for (const job of this.jobs) {
        counts.set(job.status, (counts.get(job.status) ?? 0) + 1);
      }
      const rows = [...counts.entries()].map(([status, count]) => ({
        status,
        count: String(count),
      }));
      return { rows: rows as unknown as T[], rowCount: rows.length };
    }

    if (sql.startsWith('SELECT latency_ms FROM jobs')) {
      const rows = this.jobs
        .filter((j) => j.status === 'COMPLETED' && j.latency_ms !== null)
        .map((j) => ({ latency_ms: j.latency_ms }));
      return { rows: rows as unknown as T[], rowCount: rows.length };
    }

    if (sql.startsWith('SELECT COUNT(*)::text AS count FROM jobs')) {
      const completed = this.jobs.filter((j) => j.status === 'COMPLETED').length;
      return {
        rows: [{ count: String(completed) } as unknown as T],
        rowCount: 1,
      };
    }

    throw new Error(`Unhandled SQL in test DB: ${sql}`);
  }
}

class InMemoryRedis implements RedisClient {
  lists = new Map<string, string[]>();
  zsets = new Map<string, Map<string, number>>();
  hashes = new Map<string, Record<string, string>>();
  counters = new Map<string, { value: number; expiresAt: number }>();
  published: Array<{ channel: string; message: string }> = [];

  async eval(
    _script: string,
    _numkeys: number,
    ...args: (string | number)[]
  ): Promise<unknown> {
    const key = String(args[0]);
    const limit = Number(args[1]);
    const windowSec = Number(args[2]);
    const now = Date.now();
    const existing = this.counters.get(key);
    if (!existing || existing.expiresAt <= now) {
      this.counters.set(key, { value: 1, expiresAt: now + windowSec * 1000 });
      return [1, limit - 1, windowSec];
    }
    if (existing.value + 1 > limit) {
      const ttl = Math.max(1, Math.ceil((existing.expiresAt - now) / 1000));
      return [0, 0, ttl];
    }
    existing.value += 1;
    const ttl = Math.max(1, Math.ceil((existing.expiresAt - now) / 1000));
    return [1, limit - existing.value, ttl];
  }

  async lpush(key: string, ...elements: string[]): Promise<number> {
    const list = this.lists.get(key) ?? [];
    for (const el of elements) {
      list.unshift(el);
    }
    this.lists.set(key, list);
    return list.length;
  }

  async zadd(key: string, score: number, member: string): Promise<number> {
    const zset = this.zsets.get(key) ?? new Map<string, number>();
    zset.set(member, score);
    this.zsets.set(key, zset);
    return 1;
  }

  async llen(key: string): Promise<number> {
    return (this.lists.get(key) ?? []).length;
  }

  async zcard(key: string): Promise<number> {
    return (this.zsets.get(key) ?? new Map()).size;
  }

  async hgetall(key: string): Promise<Record<string, string>> {
    return this.hashes.get(key) ?? {};
  }

  async publish(channel: string, message: string): Promise<number> {
    this.published.push({ channel, message });
    return 1;
  }

  async ping(): Promise<string> {
    return 'PONG';
  }
}

describe('Task Queue API Gateway', () => {
  let db: InMemoryDb;
  let redis: InMemoryRedis;

  beforeEach(() => {
    db = new InMemoryDb();
    redis = new InMemoryRedis();
  });

  it('enqueues priority and delayed jobs and deduplicates by Idempotency-Key', async () => {
    const { app } = await buildApp({ db, redis, rateLimitMax: 50 });

    const res1 = await app.inject({
      method: 'POST',
      url: '/api/v1/jobs',
      headers: { 'idempotency-key': 'order-tx-123' },
      payload: {
        jobType: 'report',
        priority: 8,
        payload: { reportId: 'r-1' },
      },
    });
    expect(res1.statusCode).toBe(202);
    const body1 = res1.json();
    expect(body1.status).toBe('PENDING');
    expect(body1.deduplicated).toBe(false);
    expect(await redis.llen('queue:high')).toBe(1);

    // Duplicate Idempotency-Key returns same job_id without re-enqueuing
    const res2 = await app.inject({
      method: 'POST',
      url: '/api/v1/jobs',
      headers: { 'idempotency-key': 'order-tx-123' },
      payload: {
        jobType: 'report',
        priority: 8,
        payload: { reportId: 'r-1' },
      },
    });
    expect(res2.statusCode).toBe(202);
    const body2 = res2.json();
    expect(body2.job_id).toBe(body1.job_id);
    expect(body2.deduplicated).toBe(true);
    expect(await redis.llen('queue:high')).toBe(1);

    // Delayed job routes to delayed_jobs ZSET
    const res3 = await app.inject({
      method: 'POST',
      url: '/api/v1/jobs',
      headers: { 'idempotency-key': 'delayed-job-1' },
      payload: {
        jobType: 'webhook',
        delayMs: 5000,
      },
    });
    expect(res3.statusCode).toBe(202);
    expect(await redis.zcard('delayed_jobs')).toBe(1);
    await app.close();
  });

  it('enforces atomic token-bucket rate limit with HTTP 429', async () => {
    const { app } = await buildApp({
      db,
      redis,
      rateLimitMax: 2,
      rateLimitWindowSec: 10,
    });

    const headers = { 'x-tenant-id': 'tenant-alpha' };
    const r1 = await app.inject({
      method: 'POST',
      url: '/api/v1/jobs',
      headers,
      payload: { jobType: 'compute' },
    });
    const r2 = await app.inject({
      method: 'POST',
      url: '/api/v1/jobs',
      headers,
      payload: { jobType: 'compute' },
    });
    const r3 = await app.inject({
      method: 'POST',
      url: '/api/v1/jobs',
      headers,
      payload: { jobType: 'compute' },
    });

    expect(r1.statusCode).toBe(202);
    expect(r2.statusCode).toBe(202);
    expect(r3.statusCode).toBe(429);
    expect(r3.headers['retry-after']).toBeDefined();
    expect(r3.json().error).toBe('Too Many Requests');
    await app.close();
  });

  it('lists and replays DLQ entries back into the active queue', async () => {
    const { app } = await buildApp({ db, redis });
    const now = new Date().toISOString();
    const jobId = crypto.randomUUID();
    const dlqId = crypto.randomUUID();

    db.jobs.push({
      id: jobId,
      idempotency_key: 'poison-1',
      queue_name: 'default',
      job_type: 'webhook',
      payload: { simulateFailure: true, targetUrl: 'https://example.invalid' },
      status: 'DEAD_LETTER',
      priority: 0,
      retry_count: 5,
      max_retries: 5,
      last_error: 'Simulated upstream 503',
      result: null,
      worker_id: 'worker-1',
      started_at: now,
      completed_at: null,
      latency_ms: null,
      created_at: now,
      updated_at: now,
    });

    db.dlq.push({
      id: dlqId,
      job_id: jobId,
      queue_name: 'default',
      job_type: 'webhook',
      payload: { simulateFailure: true },
      error_message: 'Simulated upstream 503',
      stack_trace: 'Error: Simulated upstream 503',
      retry_count: 5,
      replayed: false,
      replayed_at: null,
      failed_at: now,
    });

    const dlqList = await app.inject({ method: 'GET', url: '/api/v1/dlq' });
    expect(dlqList.statusCode).toBe(200);
    expect(dlqList.json().count).toBe(1);

    const replayRes = await app.inject({
      method: 'POST',
      url: `/api/v1/dlq/${dlqId}/replay`,
    });
    expect(replayRes.statusCode).toBe(202);
    expect(replayRes.json().replayed).toBe(true);
    expect(db.jobs[0].status).toBe('PENDING');
    expect(db.jobs[0].payload.simulateFailure).toBeUndefined();
    expect(await redis.llen('queue:default')).toBe(1);
    await app.close();
  });

  it('computes p50/p95 latency and active worker counts in metrics', async () => {
    const { app } = await buildApp({ db, redis });
    const now = new Date().toISOString();
    for (const latency of [10, 20, 30, 40, 100]) {
      db.jobs.push({
        id: crypto.randomUUID(),
        idempotency_key: `done-${latency}`,
        queue_name: 'default',
        job_type: 'compute',
        payload: {},
        status: 'COMPLETED',
        priority: 0,
        retry_count: 0,
        max_retries: 5,
        last_error: null,
        result: { ok: true },
        worker_id: 'worker-1',
        started_at: now,
        completed_at: now,
        latency_ms: latency,
        created_at: now,
        updated_at: now,
      });
    }

    redis.hashes.set('workers:heartbeats', {
      'worker-1': JSON.stringify({
        workerId: 'worker-1',
        status: 'idle',
        activeJobId: null,
        processedCount: 5,
        memoryRssMb: 42.5,
        cpuLoadPct: 12.1,
        updatedAt: Date.now(),
      }),
    });

    const metricsRes = await app.inject({
      method: 'GET',
      url: '/api/v1/metrics',
    });
    expect(metricsRes.statusCode).toBe(200);
    const metrics = metricsRes.json();
    expect(metrics.p50LatencyMs).toBe(30);
    expect(metrics.p95LatencyMs).toBe(100);
    expect(metrics.totals.completed).toBe(5);
    expect(metrics.activeWorkers).toHaveLength(1);
    await app.close();
  });
});

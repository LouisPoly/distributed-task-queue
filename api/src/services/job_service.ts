import crypto from 'node:crypto';
import type {
  DbPool,
  DlqRecord,
  JobRecord,
  MetricsSnapshot,
  RedisClient,
  WorkerHeartbeat,
} from '../types';

export interface EnqueueJobInput {
  idempotencyKey: string;
  queueName: string;
  jobType: string;
  payload: Record<string, unknown>;
  priority: number;
  maxRetries: number;
  delayMs: number;
}

export interface EnqueueResult {
  job: JobRecord;
  deduplicated: boolean;
}

export const TELEMETRY_CHANNEL = 'telemetry:events';

export function resolveQueueKey(priority: number): string {
  if (priority >= 5) return 'queue:high';
  if (priority >= 0) return 'queue:default';
  return 'queue:low';
}

export function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.ceil((p / 100) * sorted.length) - 1;
  return Number(sorted[Math.max(0, Math.min(sorted.length - 1, idx))].toFixed(2));
}

export class JobService {
  constructor(
    private readonly db: DbPool,
    private readonly redis: RedisClient
  ) {}

  async enqueueJob(input: EnqueueJobInput): Promise<EnqueueResult> {
    const insertSql = `
      INSERT INTO jobs (
        idempotency_key, queue_name, job_type, payload, status, priority, max_retries
      )
      VALUES ($1, $2, $3, $4::jsonb, 'PENDING', $5, $6)
      ON CONFLICT (idempotency_key) DO NOTHING
      RETURNING *
    `;

    const insertRes = await this.db.query<JobRecord>(insertSql, [
      input.idempotencyKey,
      input.queueName,
      input.jobType,
      JSON.stringify(input.payload),
      input.priority,
      input.maxRetries,
    ]);

    if (insertRes.rows.length === 0) {
      const existingRes = await this.db.query<JobRecord>(
        'SELECT * FROM jobs WHERE idempotency_key = $1',
        [input.idempotencyKey]
      );
      if (existingRes.rows.length === 0) {
        throw new Error('Failed to insert or retrieve idempotent job record.');
      }
      return { job: existingRes.rows[0], deduplicated: true };
    }

    const job = insertRes.rows[0];
    await this.dispatchToRedis(job, input.delayMs);

    await this.publishEvent('job:enqueued', {
      jobId: job.id,
      jobType: job.job_type,
      queueName: job.queue_name,
      priority: job.priority,
      status: job.status,
      delayed: input.delayMs > 0,
    });

    return { job, deduplicated: false };
  }

  async enqueueBurst(
    count: number,
    failureRate = 0.08
  ): Promise<{ enqueued: number; jobIds: string[] }> {
    const jobTypes = ['compute', 'report', 'webhook'] as const;
    const jobIds: string[] = [];

    for (let i = 0; i < count; i++) {
      const jobType = jobTypes[i % jobTypes.length];
      const priority = i % 5 === 0 ? 10 : i % 3 === 0 ? 0 : -1;
      const shouldFail = Math.random() < failureRate;

      const { job } = await this.enqueueJob({
        idempotencyKey: `burst-${Date.now()}-${i}-${crypto.randomUUID().slice(0, 8)}`,
        queueName: priority >= 5 ? 'high' : priority >= 0 ? 'default' : 'low',
        jobType,
        payload: {
          batchIndex: i,
          iterations: 500 + (i % 1500),
          simulateFailure: shouldFail,
          targetUrl: `https://example.invalid/webhook/${i}`,
        },
        priority,
        maxRetries: shouldFail ? 2 : 5,
        delayMs: 0,
      });
      jobIds.push(job.id);
    }

    return { enqueued: jobIds.length, jobIds };
  }

  async getJobById(id: string): Promise<JobRecord | null> {
    const res = await this.db.query<JobRecord>(
      'SELECT * FROM jobs WHERE id = $1',
      [id]
    );
    return res.rows[0] ?? null;
  }

  async listJobs(limit = 50, status?: string): Promise<JobRecord[]> {
    const safeLimit = Math.max(1, Math.min(200, limit));
    if (status) {
      const res = await this.db.query<JobRecord>(
        'SELECT * FROM jobs WHERE status = $1 ORDER BY created_at DESC LIMIT $2',
        [status, safeLimit]
      );
      return res.rows;
    }
    const res = await this.db.query<JobRecord>(
      'SELECT * FROM jobs ORDER BY created_at DESC LIMIT $1',
      [safeLimit]
    );
    return res.rows;
  }

  async listDlq(limit = 50, includeReplayed = false): Promise<DlqRecord[]> {
    const safeLimit = Math.max(1, Math.min(200, limit));
    const whereClause = includeReplayed ? '' : 'WHERE replayed = FALSE';
    const res = await this.db.query<DlqRecord>(
      `SELECT * FROM dead_letter_queue ${whereClause} ORDER BY failed_at DESC LIMIT $1`,
      [safeLimit]
    );
    return res.rows;
  }

  async replayDlqJob(dlqId: string): Promise<JobRecord | null> {
    const dlqRes = await this.db.query<DlqRecord>(
      'SELECT * FROM dead_letter_queue WHERE id = $1',
      [dlqId]
    );
    const dlqEntry = dlqRes.rows[0];
    if (!dlqEntry) return null;

    const jobRes = await this.db.query<JobRecord>(
      `UPDATE jobs
       SET status = 'PENDING',
           retry_count = 0,
           last_error = NULL,
           payload = COALESCE(payload, '{}'::jsonb) - 'simulateFailure',
           updated_at = NOW()
       WHERE id = $1
       RETURNING *`,
      [dlqEntry.job_id]
    );
    const job = jobRes.rows[0];
    if (!job) return null;

    await this.db.query(
      'UPDATE dead_letter_queue SET replayed = TRUE, replayed_at = NOW() WHERE id = $1',
      [dlqId]
    );

    await this.dispatchToRedis(job, 0);
    await this.publishEvent('job:replayed', {
      jobId: job.id,
      dlqId,
      status: job.status,
    });

    return job;
  }

  async replayAllDlq(): Promise<{ replayedCount: number; jobIds: string[] }> {
    const entries = await this.listDlq(100, false);
    const jobIds: string[] = [];
    for (const entry of entries) {
      const replayed = await this.replayDlqJob(entry.id);
      if (replayed) {
        jobIds.push(replayed.id);
      }
    }
    return { replayedCount: jobIds.length, jobIds };
  }

  async getMetrics(): Promise<MetricsSnapshot> {
    const [high, def, low, delayed, processing, rawWorkers, statusRes, latencyRes, throughputRes] =
      await Promise.all([
        this.redis.llen('queue:high'),
        this.redis.llen('queue:default'),
        this.redis.llen('queue:low'),
        this.redis.zcard('delayed_jobs'),
        this.redis.llen('active_processing'),
        this.redis.hgetall('workers:heartbeats'),
        this.db.query<{ status: string; count: string }>(
          'SELECT status, COUNT(*)::text AS count FROM jobs GROUP BY status'
        ),
        this.db.query<{ latency_ms: number }>(
          `SELECT latency_ms FROM jobs
           WHERE status = 'COMPLETED' AND latency_ms IS NOT NULL
           ORDER BY completed_at DESC LIMIT 200`
        ),
        this.db.query<{ count: string }>(
          `SELECT COUNT(*)::text AS count FROM jobs
           WHERE status = 'COMPLETED' AND completed_at >= NOW() - INTERVAL '10 seconds'`
        ),
      ]);

    const totals = {
      pending: 0,
      active: 0,
      completed: 0,
      failed: 0,
      deadLetter: 0,
    };

    for (const row of statusRes.rows) {
      const n = Number(row.count);
      if (row.status === 'PENDING') totals.pending = n;
      else if (row.status === 'ACTIVE') totals.active = n;
      else if (row.status === 'COMPLETED') totals.completed = n;
      else if (row.status === 'FAILED') totals.failed = n;
      else if (row.status === 'DEAD_LETTER') totals.deadLetter = n;
    }

    const latencies = latencyRes.rows
      .map((r) => Number(r.latency_ms))
      .filter((n) => Number.isFinite(n))
      .sort((a, b) => a - b);

    const recentCompleted = Number(throughputRes.rows[0]?.count ?? 0);
    const throughputPerSec = Number((recentCompleted / 10).toFixed(2));

    const now = Date.now();
    const activeWorkers: WorkerHeartbeat[] = [];
    for (const raw of Object.values(rawWorkers)) {
      try {
        const parsed = JSON.parse(raw) as WorkerHeartbeat;
        if (now - parsed.updatedAt <= 10_000) {
          activeWorkers.push(parsed);
        }
      } catch {
        // Ignore malformed heartbeat entry
      }
    }
    activeWorkers.sort((a, b) => a.workerId.localeCompare(b.workerId));

    return {
      throughputPerSec,
      p50LatencyMs: percentile(latencies, 50),
      p95LatencyMs: percentile(latencies, 95),
      queues: {
        high,
        default: def,
        low,
        delayed,
        processing,
      },
      totals,
      activeWorkers,
    };
  }

  private async dispatchToRedis(job: JobRecord, delayMs: number): Promise<void> {
    if (delayMs > 0) {
      const runAt = Date.now() + delayMs;
      await this.redis.zadd('delayed_jobs', runAt, job.id);
      return;
    }
    const queueKey = resolveQueueKey(job.priority);
    await this.redis.lpush(queueKey, job.id);
  }

  private async publishEvent(
    type:
      | 'job:enqueued'
      | 'job:started'
      | 'job:completed'
      | 'job:failed'
      | 'job:dead_letter'
      | 'job:replayed',
    data: Record<string, unknown>
  ): Promise<void> {
    const event = JSON.stringify({
      type,
      timestamp: new Date().toISOString(),
      data,
    });
    await this.redis.publish(TELEMETRY_CHANNEL, event);
  }
}

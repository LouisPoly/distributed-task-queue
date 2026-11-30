import os from 'node:os';
import type { WorkerConfig } from './config';
import { moveToDeadLetterQueue, TELEMETRY_CHANNEL } from './dlq';
import {
  acquireJobLock,
  clearJobHeartbeat,
  jobLockKey,
  releaseJobLock,
  setJobHeartbeat,
} from './lock';
import { runJobProcessor } from './processors';
import { computeBackoffDelayMs } from './retry';
import type { JobRow, WorkerDb, WorkerRedis } from './types';

const PRIORITY_QUEUES = ['queue:high', 'queue:default', 'queue:low'] as const;
const ACTIVE_LIST = 'active_processing';
const DELAYED_ZSET = 'delayed_jobs';

export async function withTimeout<T>(
  promise: Promise<T>,
  timeoutMs: number,
  label: string
): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const timeoutPromise = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => {
      reject(new Error(`${label} timed out after ${timeoutMs}ms`));
    }, timeoutMs);
  });

  try {
    return await Promise.race([promise, timeoutPromise]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

export class WorkerConsumer {
  private running = false;
  private activeCount = 0;
  private processedCount = 0;
  private activeJobId: string | null = null;
  private schedulerTimer: NodeJS.Timeout | null = null;
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private drainResolvers: Array<() => void> = [];

  constructor(
    private readonly db: WorkerDb,
    private readonly redis: WorkerRedis,
    private readonly config: WorkerConfig
  ) {}

  start(): void {
    if (this.running) return;
    this.running = true;

    void this.publishWorkerHeartbeat();

    this.heartbeatTimer = setInterval(() => {
      void this.publishWorkerHeartbeat();
    }, 2000);

    this.schedulerTimer = setInterval(() => {
      void this.promoteDelayedJobs();
      void this.reclaimOrphanedJobs();
    }, 1000);

    for (let i = 0; i < this.config.concurrency; i++) {
      void this.consumeLoop(i);
    }
  }

  async stop(): Promise<void> {
    this.running = false;
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.schedulerTimer) {
      clearInterval(this.schedulerTimer);
      this.schedulerTimer = null;
    }

    if (this.activeCount > 0) {
      await new Promise<void>((resolve) => {
        this.drainResolvers.push(resolve);
      });
    }
  }

  async claimNextJobId(useBlocking = true): Promise<string | null> {
    for (const queue of PRIORITY_QUEUES) {
      const jobId = await this.redis.rpoplpush(queue, ACTIVE_LIST);
      if (jobId) return jobId;
    }

    if (!useBlocking) return null;
    return this.redis.brpoplpush('queue:default', ACTIVE_LIST, 1);
  }

  async processJobById(jobId: string): Promise<'completed' | 'retried' | 'dlq' | 'skipped'> {
    const acquired = await acquireJobLock(
      this.redis,
      jobId,
      this.config.workerId,
      this.config.lockLeaseMs
    );
    if (!acquired) {
      return 'skipped';
    }

    this.activeJobId = jobId;
    await setJobHeartbeat(
      this.redis,
      this.config.workerId,
      jobId,
      this.config.heartbeatTtlSec
    );

    const jobHeartbeat = setInterval(() => {
      void setJobHeartbeat(
        this.redis,
        this.config.workerId,
        jobId,
        this.config.heartbeatTtlSec
      );
    }, Math.max(1000, Math.floor((this.config.heartbeatTtlSec * 1000) / 2)));

    try {
      const res = await this.db.query<JobRow>(
        'SELECT * FROM jobs WHERE id = $1',
        [jobId]
      );
      const job = res.rows[0];
      if (!job || job.status === 'COMPLETED' || job.status === 'DEAD_LETTER') {
        await this.redis.lrem(ACTIVE_LIST, 1, jobId);
        return 'skipped';
      }

      const startMs = Date.now();
      await this.db.query(
        `UPDATE jobs
         SET status = 'ACTIVE',
             worker_id = $2,
             started_at = NOW(),
             updated_at = NOW()
         WHERE id = $1`,
        [jobId, this.config.workerId]
      );

      await this.publishEvent('job:started', {
        jobId,
        jobType: job.job_type,
        workerId: this.config.workerId,
        attempt: job.retry_count + 1,
      });

      const result = await withTimeout(
        runJobProcessor(job),
        this.config.jobTimeoutMs,
        `Job ${jobId}`
      );

      const latencyMs = Number(
        Math.max(1, Date.now() - startMs).toFixed(2)
      );

      await this.db.query(
        `UPDATE jobs
         SET status = 'COMPLETED',
             result = $2::jsonb,
             latency_ms = $3,
             completed_at = NOW(),
             updated_at = NOW()
         WHERE id = $1`,
        [jobId, JSON.stringify(result), latencyMs]
      );

      await this.redis.lrem(ACTIVE_LIST, 1, jobId);
      this.processedCount += 1;

      await this.publishEvent('job:completed', {
        jobId,
        jobType: job.job_type,
        workerId: this.config.workerId,
        latencyMs,
      });

      return 'completed';
    } catch (err) {
      const error = err instanceof Error ? err : new Error(String(err));
      const res = await this.db.query<JobRow>(
        'SELECT * FROM jobs WHERE id = $1',
        [jobId]
      );
      const job = res.rows[0];

      if (!job) {
        await this.redis.lrem(ACTIVE_LIST, 1, jobId);
        return 'skipped';
      }

      const nextRetry = job.retry_count + 1;
      await this.redis.lrem(ACTIVE_LIST, 1, jobId);

      if (nextRetry > job.max_retries) {
        await moveToDeadLetterQueue(
          this.db,
          this.redis,
          { ...job, retry_count: nextRetry },
          error
        );
        return 'dlq';
      }

      const backoffMs = computeBackoffDelayMs(
        nextRetry,
        this.config.baseRetryDelayMs,
        this.config.maxRetryDelayMs
      );
      const retryAtMs = Date.now() + backoffMs;

      await this.db.query(
        `UPDATE jobs
         SET status = 'FAILED',
             retry_count = $2,
             last_error = $3,
             updated_at = NOW()
         WHERE id = $1`,
        [jobId, nextRetry, error.message]
      );

      await this.redis.zadd(DELAYED_ZSET, retryAtMs, jobId);

      await this.publishEvent('job:failed', {
        jobId,
        jobType: job.job_type,
        workerId: this.config.workerId,
        retryCount: nextRetry,
        maxRetries: job.max_retries,
        nextRetryDelayMs: backoffMs,
        error: error.message,
      });

      return 'retried';
    } finally {
      clearInterval(jobHeartbeat);
      this.activeJobId = null;
      await clearJobHeartbeat(this.redis, this.config.workerId, jobId);
      await releaseJobLock(this.redis, jobId, this.config.workerId);
    }
  }

  async promoteDelayedJobs(nowMs = Date.now()): Promise<number> {
    const dueIds = await this.redis.zrangebyscore(
      DELAYED_ZSET,
      '-inf',
      nowMs,
      'LIMIT',
      0,
      50
    );
    if (dueIds.length === 0) return 0;

    let moved = 0;
    for (const id of dueIds) {
      const removed = await this.redis.zrem(DELAYED_ZSET, id);
      if (removed > 0) {
        await this.db.query(
          `UPDATE jobs SET status = 'PENDING', updated_at = NOW() WHERE id = $1 AND status = 'FAILED'`,
          [id]
        );
        await this.redis.lpush('queue:default', id);
        moved += 1;
      }
    }
    return moved;
  }

  async reclaimOrphanedJobs(): Promise<number> {
    const activeIds = await this.redis.lrange(ACTIVE_LIST, 0, 50);
    let reclaimed = 0;

    for (const jobId of activeIds) {
      const [lockOwner, heartbeats] = await Promise.all([
        this.redis.get(jobLockKey(jobId)),
        this.redis.keys(`worker:*:job:${jobId}`),
      ]);

      if (!lockOwner && heartbeats.length === 0) {
        const removed = await this.redis.lrem(ACTIVE_LIST, 1, jobId);
        if (removed > 0) {
          await this.db.query(
            `UPDATE jobs SET status = 'PENDING', updated_at = NOW() WHERE id = $1 AND status = 'ACTIVE'`,
            [jobId]
          );
          await this.redis.lpush('queue:default', jobId);
          reclaimed += 1;
        }
      }
    }
    return reclaimed;
  }

  private async consumeLoop(_slot: number): Promise<void> {
    while (this.running) {
      try {
        const jobId = await this.claimNextJobId(true);
        if (!jobId) continue;

        this.activeCount += 1;
        try {
          await this.processJobById(jobId);
        } finally {
          this.activeCount -= 1;
          if (!this.running && this.activeCount === 0) {
            for (const resolve of this.drainResolvers.splice(0)) {
              resolve();
            }
          }
        }
      } catch {
        if (this.running) {
          await new Promise((resolve) => setTimeout(resolve, 250));
        }
      }
    }
  }

  private async publishWorkerHeartbeat(): Promise<void> {
    try {
      const rssMb = Number(
        (process.memoryUsage().rss / (1024 * 1024)).toFixed(1)
      );
      const loadAvg = os.loadavg()[0] ?? 0;
      const payload = {
        workerId: this.config.workerId,
        status: this.activeCount > 0 ? 'busy' : 'idle',
        activeJobId: this.activeJobId,
        processedCount: this.processedCount,
        memoryRssMb: rssMb,
        cpuLoadPct: Number(Math.min(100, loadAvg * 25).toFixed(1)),
        updatedAt: Date.now(),
      };
      await this.redis.hset(
        'workers:heartbeats',
        this.config.workerId,
        JSON.stringify(payload)
      );
    } catch {
      // Ignore transient heartbeat errors
    }
  }

  private async publishEvent(
    type: 'job:started' | 'job:completed' | 'job:failed',
    data: Record<string, unknown>
  ): Promise<void> {
    await this.redis.publish(
      TELEMETRY_CHANNEL,
      JSON.stringify({
        type,
        timestamp: new Date().toISOString(),
        data,
      })
    );
  }
}

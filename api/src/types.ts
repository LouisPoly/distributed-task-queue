export type JobStatus =
  | 'PENDING'
  | 'ACTIVE'
  | 'COMPLETED'
  | 'FAILED'
  | 'DEAD_LETTER';

export interface JobRecord {
  id: string;
  idempotency_key: string;
  queue_name: string;
  job_type: string;
  payload: Record<string, unknown>;
  status: JobStatus;
  priority: number;
  retry_count: number;
  max_retries: number;
  last_error: string | null;
  result: Record<string, unknown> | null;
  worker_id: string | null;
  started_at: string | null;
  completed_at: string | null;
  latency_ms: number | null;
  created_at: string;
  updated_at: string;
}

export interface DlqRecord {
  id: string;
  job_id: string;
  queue_name: string;
  job_type: string;
  payload: Record<string, unknown>;
  error_message: string;
  stack_trace: string | null;
  retry_count: number;
  replayed: boolean;
  replayed_at: string | null;
  failed_at: string;
}

export interface WorkerHeartbeat {
  workerId: string;
  status: 'idle' | 'busy';
  activeJobId: string | null;
  processedCount: number;
  memoryRssMb: number;
  cpuLoadPct: number;
  updatedAt: number;
}

export interface TelemetryEvent {
  type:
    | 'job:enqueued'
    | 'job:started'
    | 'job:completed'
    | 'job:failed'
    | 'job:dead_letter'
    | 'job:replayed'
    | 'metrics:snapshot';
  timestamp: string;
  data: Record<string, unknown>;
}

export interface MetricsSnapshot {
  throughputPerSec: number;
  p50LatencyMs: number;
  p95LatencyMs: number;
  queues: {
    high: number;
    default: number;
    low: number;
    delayed: number;
    processing: number;
  };
  totals: {
    pending: number;
    active: number;
    completed: number;
    failed: number;
    deadLetter: number;
  };
  activeWorkers: WorkerHeartbeat[];
}

export interface QueryResult<T = Record<string, unknown>> {
  rows: T[];
  rowCount: number | null;
}

export interface DbPool {
  query<T = Record<string, unknown>>(
    text: string,
    params?: unknown[]
  ): Promise<QueryResult<T>>;
}

export interface RedisClient {
  eval(
    script: string,
    numkeys: number,
    ...args: (string | number)[]
  ): Promise<unknown>;
  lpush(key: string, ...elements: string[]): Promise<number>;
  zadd(key: string, score: number, member: string): Promise<number>;
  llen(key: string): Promise<number>;
  zcard(key: string): Promise<number>;
  hgetall(key: string): Promise<Record<string, string>>;
  publish(channel: string, message: string): Promise<number>;
  ping(): Promise<string>;
}

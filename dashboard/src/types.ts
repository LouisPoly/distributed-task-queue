export type JobStatus =
  | 'PENDING'
  | 'ACTIVE'
  | 'COMPLETED'
  | 'FAILED'
  | 'DEAD_LETTER';

export interface JobItem {
  id: string;
  job_type: string;
  queue_name: string;
  status: JobStatus;
  priority: number;
  retry_count: number;
  max_retries: number;
  latency_ms: number | null;
  last_error: string | null;
  worker_id: string | null;
  updated_at: string;
}

export interface DlqItem {
  id: string;
  job_id: string;
  queue_name: string;
  job_type: string;
  error_message: string;
  stack_trace: string | null;
  retry_count: number;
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

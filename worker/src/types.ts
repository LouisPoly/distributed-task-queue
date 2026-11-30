export type JobStatus =
  | 'PENDING'
  | 'ACTIVE'
  | 'COMPLETED'
  | 'FAILED'
  | 'DEAD_LETTER';

export interface JobRow {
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
  created_at: string;
}

export interface QueryResult<T = Record<string, unknown>> {
  rows: T[];
  rowCount: number | null;
}

export interface WorkerDb {
  query<T = Record<string, unknown>>(
    text: string,
    params?: unknown[]
  ): Promise<QueryResult<T>>;
}

export interface WorkerRedis {
  set(
    key: string,
    value: string,
    pxToken: 'PX',
    ms: number,
    nxToken: 'NX'
  ): Promise<'OK' | null>;
  set(
    key: string,
    value: string,
    exToken: 'EX',
    sec: number
  ): Promise<'OK' | null>;
  get(key: string): Promise<string | null>;
  del(...keys: string[]): Promise<number>;
  eval(
    script: string,
    numkeys: number,
    ...args: (string | number)[]
  ): Promise<unknown>;
  rpoplpush(source: string, destination: string): Promise<string | null>;
  brpoplpush(
    source: string,
    destination: string,
    timeout: number
  ): Promise<string | null>;
  lrem(key: string, count: number, element: string): Promise<number>;
  lrange(key: string, start: number, stop: number): Promise<string[]>;
  lpush(key: string, ...elements: string[]): Promise<number>;
  zadd(key: string, score: number, member: string): Promise<number>;
  zrangebyscore(
    key: string,
    min: number | string,
    max: number | string,
    limitToken: 'LIMIT',
    offset: number,
    count: number
  ): Promise<string[]>;
  zrem(key: string, ...members: string[]): Promise<number>;
  keys(pattern: string): Promise<string[]>;
  hset(key: string, field: string, value: string): Promise<number>;
  publish(channel: string, message: string): Promise<number>;
}

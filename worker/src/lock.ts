import type { WorkerRedis } from './types';

const RELEASE_LOCK_LUA = `
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
`;

export function jobLockKey(jobId: string): string {
  return `lock:job:${jobId}`;
}

export function jobHeartbeatKey(workerId: string, jobId: string): string {
  return `worker:${workerId}:job:${jobId}`;
}

export async function acquireJobLock(
  redis: WorkerRedis,
  jobId: string,
  workerId: string,
  leaseMs: number
): Promise<boolean> {
  const res = await redis.set(jobLockKey(jobId), workerId, 'PX', leaseMs, 'NX');
  return res === 'OK';
}

export async function releaseJobLock(
  redis: WorkerRedis,
  jobId: string,
  workerId: string
): Promise<boolean> {
  const deleted = await redis.eval(
    RELEASE_LOCK_LUA,
    1,
    jobLockKey(jobId),
    workerId
  );
  return Number(deleted) === 1;
}

export async function setJobHeartbeat(
  redis: WorkerRedis,
  workerId: string,
  jobId: string,
  ttlSec: number
): Promise<void> {
  await redis.set(jobHeartbeatKey(workerId, jobId), 'active', 'EX', ttlSec);
}

export async function clearJobHeartbeat(
  redis: WorkerRedis,
  workerId: string,
  jobId: string
): Promise<void> {
  await redis.del(jobHeartbeatKey(workerId, jobId));
}

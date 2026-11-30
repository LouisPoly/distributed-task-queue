import type { JobRow, WorkerDb, WorkerRedis } from './types';

export const TELEMETRY_CHANNEL = 'telemetry:events';

export async function moveToDeadLetterQueue(
  db: WorkerDb,
  redis: WorkerRedis,
  job: JobRow,
  err: Error
): Promise<void> {
  await db.query(
    `UPDATE jobs
     SET status = 'DEAD_LETTER',
         last_error = $2,
         updated_at = NOW()
     WHERE id = $1`,
    [job.id, err.message]
  );

  await db.query(
    `INSERT INTO dead_letter_queue (
       job_id, queue_name, job_type, payload, error_message, stack_trace, retry_count
     ) VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7)`,
    [
      job.id,
      job.queue_name,
      job.job_type,
      JSON.stringify(job.payload),
      err.message,
      err.stack ?? err.message,
      job.retry_count,
    ]
  );

  await redis.publish(
    TELEMETRY_CHANNEL,
    JSON.stringify({
      type: 'job:dead_letter',
      timestamp: new Date().toISOString(),
      data: {
        jobId: job.id,
        jobType: job.job_type,
        error: err.message,
        retryCount: job.retry_count,
      },
    })
  );
}

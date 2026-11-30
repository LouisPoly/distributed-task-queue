import crypto from 'node:crypto';
import type { JobRow } from '../types';

export async function runJobProcessor(
  job: JobRow
): Promise<Record<string, unknown>> {
  const payload = job.payload ?? {};

  if (payload.simulateFailure === true) {
    throw new Error(
      `Simulated processing failure for ${job.job_type} job ${job.id}`
    );
  }

  const simulatedDelay = Math.min(
    250,
    Math.max(5, Number(payload.durationMs ?? 15))
  );
  await new Promise((resolve) => setTimeout(resolve, simulatedDelay));

  if (job.job_type === 'report') {
    const rows = Number(payload.iterations ?? 250);
    return {
      reportGenerated: true,
      rowsAggregated: rows,
      checksum: crypto
        .createHash('sha256')
        .update(`${job.id}:${rows}`)
        .digest('hex')
        .slice(0, 16),
    };
  }

  if (job.job_type === 'webhook') {
    return {
      delivered: true,
      targetUrl: String(payload.targetUrl ?? 'https://example.invalid/hook'),
      httpStatus: 200,
    };
  }

  const iterations = Math.min(5000, Math.max(100, Number(payload.iterations ?? 500)));
  let acc = 0;
  for (let i = 1; i <= iterations; i++) {
    acc = (acc + i * 31) % 1_000_000_007;
  }

  return {
    computed: true,
    iterations,
    digest: acc,
  };
}

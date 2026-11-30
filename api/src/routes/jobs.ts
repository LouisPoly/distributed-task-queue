import type { FastifyInstance, FastifyPluginAsync } from 'fastify';
import { z } from 'zod';
import { resolveIdempotencyKey } from '../middleware/idempotency';
import type { JobService } from '../services/job_service';

const createJobSchema = z.object({
  queueName: z.string().min(1).max(64).default('default'),
  jobType: z.enum(['compute', 'report', 'webhook']).default('compute'),
  payload: z.record(z.unknown()).default({}),
  priority: z.number().int().min(-10).max(10).default(0),
  maxRetries: z.number().int().min(0).max(10).default(5),
  delayMs: z.number().int().min(0).max(86_400_000).default(0),
});

const burstSchema = z.object({
  count: z.number().int().min(1).max(500).default(50),
  failureRate: z.number().min(0).max(1).default(0.1),
});

const listQuerySchema = z.object({
  limit: z.coerce.number().int().min(1).max(200).default(50),
  status: z
    .enum(['PENDING', 'ACTIVE', 'COMPLETED', 'FAILED', 'DEAD_LETTER'])
    .optional(),
});

export interface JobRoutesOptions {
  jobService: JobService;
  rateLimitPreHandler: (
    req: Parameters<typeof resolveIdempotencyKey>[0],
    reply: Parameters<typeof resolveIdempotencyKey>[1]
  ) => Promise<void>;
}

export const jobRoutes: FastifyPluginAsync<JobRoutesOptions> = async (
  app: FastifyInstance,
  opts
) => {
  const { jobService, rateLimitPreHandler } = opts;

  app.post(
    '/api/v1/jobs',
    {
      preHandler: [rateLimitPreHandler, resolveIdempotencyKey],
    },
    async (request, reply) => {
      const parsed = createJobSchema.safeParse(request.body ?? {});
      if (!parsed.success) {
        return reply.code(400).send({
          error: 'Validation Error',
          details: parsed.error.flatten(),
        });
      }

      const idempotencyKey = request.idempotencyKey;
      if (!idempotencyKey) {
        return reply.code(400).send({ error: 'Missing idempotency key' });
      }

      const { job, deduplicated } = await jobService.enqueueJob({
        idempotencyKey,
        queueName: parsed.data.queueName,
        jobType: parsed.data.jobType,
        payload: parsed.data.payload,
        priority: parsed.data.priority,
        maxRetries: parsed.data.maxRetries,
        delayMs: parsed.data.delayMs,
      });

      return reply.code(202).send({
        job_id: job.id,
        idempotency_key: job.idempotency_key,
        status: job.status,
        queue_name: job.queue_name,
        priority: job.priority,
        deduplicated,
      });
    }
  );

  app.post(
    '/api/v1/jobs/burst',
    {
      preHandler: [rateLimitPreHandler],
    },
    async (request, reply) => {
      const parsed = burstSchema.safeParse(request.body ?? {});
      if (!parsed.success) {
        return reply.code(400).send({
          error: 'Validation Error',
          details: parsed.error.flatten(),
        });
      }

      const result = await jobService.enqueueBurst(
        parsed.data.count,
        parsed.data.failureRate
      );
      return reply.code(202).send(result);
    }
  );

  app.get('/api/v1/jobs', async (request, reply) => {
    const parsed = listQuerySchema.safeParse(request.query ?? {});
    if (!parsed.success) {
      return reply.code(400).send({
        error: 'Validation Error',
        details: parsed.error.flatten(),
      });
    }

    const jobs = await jobService.listJobs(parsed.data.limit, parsed.data.status);
    return reply.send({ jobs, count: jobs.length });
  });

  app.get<{ Params: { id: string } }>(
    '/api/v1/jobs/:id',
    async (request, reply) => {
      const job = await jobService.getJobById(request.params.id);
      if (!job) {
        return reply.code(404).send({ error: 'Job not found' });
      }
      return reply.send({ job });
    }
  );
};

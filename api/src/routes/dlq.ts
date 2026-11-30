import type { FastifyInstance, FastifyPluginAsync } from 'fastify';
import { z } from 'zod';
import type { JobService } from '../services/job_service';

const dlqQuerySchema = z.object({
  limit: z.coerce.number().int().min(1).max(200).default(50),
  includeReplayed: z.coerce.boolean().default(false),
});

export interface DlqRoutesOptions {
  jobService: JobService;
}

export const dlqRoutes: FastifyPluginAsync<DlqRoutesOptions> = async (
  app: FastifyInstance,
  opts
) => {
  const { jobService } = opts;

  app.get('/api/v1/dlq', async (request, reply) => {
    const parsed = dlqQuerySchema.safeParse(request.query ?? {});
    if (!parsed.success) {
      return reply.code(400).send({
        error: 'Validation Error',
        details: parsed.error.flatten(),
      });
    }

    const items = await jobService.listDlq(
      parsed.data.limit,
      parsed.data.includeReplayed
    );
    return reply.send({ items, count: items.length });
  });

  app.post('/api/v1/dlq/replay', async (_request, reply) => {
    const result = await jobService.replayAllDlq();
    return reply.code(202).send(result);
  });

  app.post<{ Params: { id: string } }>(
    '/api/v1/dlq/:id/replay',
    async (request, reply) => {
      const job = await jobService.replayDlqJob(request.params.id);
      if (!job) {
        return reply.code(404).send({ error: 'DLQ entry not found' });
      }
      return reply.code(202).send({
        replayed: true,
        job_id: job.id,
        status: job.status,
      });
    }
  );
};

import type { FastifyInstance, FastifyPluginAsync } from 'fastify';
import type { JobService } from '../services/job_service';
import type { DbPool, RedisClient } from '../types';

export interface MetricsRoutesOptions {
  jobService: JobService;
  db: DbPool;
  redis: RedisClient;
}

export const metricsRoutes: FastifyPluginAsync<MetricsRoutesOptions> = async (
  app: FastifyInstance,
  opts
) => {
  const { jobService, db, redis } = opts;

  app.get('/health', async (_request, reply) => {
    try {
      await Promise.all([db.query('SELECT 1'), redis.ping()]);
      return reply.send({ status: 'ok', timestamp: new Date().toISOString() });
    } catch (err) {
      return reply.code(503).send({
        status: 'degraded',
        error: err instanceof Error ? err.message : 'Dependency check failed',
      });
    }
  });

  app.get('/api/v1/metrics', async (_request, reply) => {
    const metrics = await jobService.getMetrics();
    return reply.send(metrics);
  });
};

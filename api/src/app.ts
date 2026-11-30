import Fastify, { type FastifyInstance } from 'fastify';
import cors from '@fastify/cors';
import websocket from '@fastify/websocket';
import { createRateLimiter } from './middleware/rate_limiter';
import { JobService } from './services/job_service';
import { TelemetryHub } from './services/telemetry_hub';
import { jobRoutes } from './routes/jobs';
import { dlqRoutes } from './routes/dlq';
import { metricsRoutes } from './routes/metrics';
import type { DbPool, RedisClient } from './types';

export interface BuildAppDependencies {
  db: DbPool;
  redis: RedisClient;
  rateLimitMax?: number;
  rateLimitWindowSec?: number;
  metricsIntervalMs?: number;
  enableLogger?: boolean;
}

export async function buildApp(deps: BuildAppDependencies): Promise<{
  app: FastifyInstance;
  jobService: JobService;
  telemetryHub: TelemetryHub;
}> {
  const app = Fastify({
    logger: deps.enableLogger ?? false,
  });

  await app.register(cors, { origin: true });
  await app.register(websocket);

  const jobService = new JobService(deps.db, deps.redis);
  const telemetryHub = new TelemetryHub(
    jobService,
    deps.metricsIntervalMs ?? 500
  );

  const rateLimitPreHandler = createRateLimiter({
    redis: deps.redis,
    limit: deps.rateLimitMax ?? 200,
    windowSec: deps.rateLimitWindowSec ?? 10,
  });

  await app.register(jobRoutes, { jobService, rateLimitPreHandler });
  await app.register(dlqRoutes, { jobService });
  await app.register(metricsRoutes, {
    jobService,
    db: deps.db,
    redis: deps.redis,
  });

  app.get('/ws/telemetry', { websocket: true }, (socket) => {
    telemetryHub.addClient(socket);
  });

  return { app, jobService, telemetryHub };
}

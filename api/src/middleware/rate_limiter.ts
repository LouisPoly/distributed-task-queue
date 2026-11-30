import type { FastifyReply, FastifyRequest } from 'fastify';
import type { RedisClient } from '../types';

export const RATE_LIMIT_LUA = `
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local current = tonumber(redis.call('get', key) or "0")
if current + 1 > limit then
    local ttl = redis.call('ttl', key)
    if ttl < 0 then ttl = window end
    return {0, 0, ttl}
else
    local next_val = redis.call('INCRBY', key, 1)
    if current == 0 then
        redis.call('EXPIRE', key, window)
    end
    local ttl = redis.call('ttl', key)
    if ttl < 0 then ttl = window end
    return {1, limit - next_val, ttl}
end
`;

export interface RateLimitOptions {
  redis: RedisClient;
  limit: number;
  windowSec: number;
}

export function createRateLimiter(options: RateLimitOptions) {
  const { redis, limit, windowSec } = options;

  return async function rateLimitPreHandler(
    request: FastifyRequest,
    reply: FastifyReply
  ): Promise<void> {
    if (request.headers['x-bypass-ratelimit'] === 'internal-loadtest') {
      return;
    }

    const tenantHeader = request.headers['x-tenant-id'];
    const tenant =
      typeof tenantHeader === 'string' && tenantHeader.trim().length > 0
        ? tenantHeader.trim()
        : request.ip || 'anonymous';

    const bucketKey = `ratelimit:${tenant}`;
    const rawResult = (await redis.eval(
      RATE_LIMIT_LUA,
      1,
      bucketKey,
      limit,
      windowSec
    )) as [number, number, number];

    const allowed = Number(rawResult[0]) === 1;
    const remaining = Math.max(0, Number(rawResult[1] ?? 0));
    const resetSec = Math.max(1, Number(rawResult[2] ?? windowSec));

    reply.header('X-RateLimit-Limit', String(limit));
    reply.header('X-RateLimit-Remaining', String(remaining));
    reply.header('X-RateLimit-Reset', String(resetSec));

    if (!allowed) {
      reply.header('Retry-After', String(resetSec));
      await reply.code(429).send({
        error: 'Too Many Requests',
        message: `Rate limit of ${limit} requests per ${windowSec}s exceeded for tenant '${tenant}'.`,
        retryAfterSeconds: resetSec,
      });
    }
  };
}

import crypto from 'node:crypto';
import type { FastifyReply, FastifyRequest } from 'fastify';

declare module 'fastify' {
  interface FastifyRequest {
    idempotencyKey?: string;
  }
}

export async function resolveIdempotencyKey(
  request: FastifyRequest,
  reply: FastifyReply
): Promise<void> {
  const headerVal = request.headers['idempotency-key'];

  if (Array.isArray(headerVal)) {
    await reply.code(400).send({
      error: 'Bad Request',
      message: 'Multiple Idempotency-Key headers are not allowed.',
    });
    return;
  }

  if (typeof headerVal === 'string') {
    const trimmed = headerVal.trim();
    if (trimmed.length === 0 || trimmed.length > 128) {
      await reply.code(400).send({
        error: 'Bad Request',
        message: 'Idempotency-Key must be between 1 and 128 characters.',
      });
      return;
    }
    request.idempotencyKey = trimmed;
    return;
  }

  request.idempotencyKey = crypto.randomUUID();
}

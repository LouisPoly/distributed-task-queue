import fs from 'node:fs';
import path from 'node:path';
import { Pool } from 'pg';
import type { DbPool } from '../types';

export function createPgPool(databaseUrl: string, max: number): Pool {
  return new Pool({
    connectionString: databaseUrl,
    max,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 5_000,
  });
}

export function resolveSchemaPath(): string {
  const localPath = path.join(__dirname, 'schema.sql');
  if (fs.existsSync(localPath)) {
    return localPath;
  }
  return path.resolve(__dirname, '../../src/db/schema.sql');
}

export async function ensureSchema(
  pool: DbPool,
  maxAttempts = 10,
  delayMs = 1500
): Promise<void> {
  const schemaPath = resolveSchemaPath();
  const sql = fs.readFileSync(schemaPath, 'utf8');

  let lastErr: unknown;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      await pool.query(sql);
      return;
    } catch (err) {
      lastErr = err;
      if (attempt < maxAttempts) {
        await new Promise((resolve) => setTimeout(resolve, delayMs));
      }
    }
  }
  throw lastErr;
}

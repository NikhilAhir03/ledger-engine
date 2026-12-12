import { ConflictException, UnprocessableEntityException } from '@nestjs/common';
import { createHash } from 'crypto';
import { PoolClient } from 'pg';

export function hashRequest(scope: string, body: unknown) {
  return createHash('sha256').update(scope + ':' + JSON.stringify(body)).digest('hex');
}

/**
 * Claims an idempotency key inside the caller's transaction.
 * Returns { replay } with the stored response if the key was already completed,
 * or { replay: undefined } if this request now owns the key.
 * If a concurrent request holds the key, Postgres blocks here until it commits or rolls back.
 */
export async function claimIdempotencyKey(c: PoolClient, key: string, requestHash: string) {
  const claimed = await c.query(
    `INSERT INTO idempotency_keys (key, request_hash) VALUES ($1, $2)
     ON CONFLICT (key) DO NOTHING RETURNING key`,
    [key, requestHash],
  );
  if (claimed.rowCount === 1) return { replay: undefined };

  const { rows } = await c.query(`SELECT request_hash, response FROM idempotency_keys WHERE key = $1`, [key]);
  if (rows[0].request_hash !== requestHash) {
    throw new UnprocessableEntityException('idempotency key reused with a different request');
  }
  if (!rows[0].response) throw new ConflictException('request with this key is still in progress');
  return { replay: { ...rows[0].response, replayed: true } };
}

export async function saveIdempotentResponse(c: PoolClient, key: string, response: unknown) {
  await c.query(`UPDATE idempotency_keys SET response = $2 WHERE key = $1`, [key, response]);
}

/**
 * A retry can arrive after its idempotency record was cleaned up. The unique key on the
 * transaction / payout still stops the second execution; report that as 409 instead of 500.
 */
export function rethrowExpiredKey(err: unknown): never {
  const e = err as { code?: string; constraint?: string };
  if (e?.code === '23505' && /idempotency_key/.test(e.constraint ?? '')) {
    throw new ConflictException('this Idempotency-Key was already used and its stored response has expired');
  }
  throw err;
}

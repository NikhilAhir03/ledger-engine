import 'dotenv/config';
import { setDefaultAutoSelectFamilyAttemptTimeout } from 'net';

/** Shared HTTP helpers for the test scripts. Set API_KEY when the server runs with API_KEYS. */
// 127.0.0.1 instead of "localhost": a name makes Node try IPv6 and IPv4 with a 250 ms limit per attempt,
// and the tests open hundreds of connections at once, which is enough to hit that limit on a busy machine.
export const BASE = process.env.BASE_URL ?? `http://127.0.0.1:${process.env.PORT ?? 3000}`;
setDefaultAutoSelectFamilyAttemptTimeout(5000); // for BASE_URL values that do use a host name
export const authHeaders: Record<string, string> = process.env.API_KEY ? { authorization: `Bearer ${process.env.API_KEY}` } : {};

export async function call(method: string, path: string, body?: unknown, idempotencyKey?: string) {
  const res = await fetch(BASE + path, {
    method,
    headers: {
      'content-type': 'application/json',
      ...authHeaders,
      ...(idempotencyKey ? { 'idempotency-key': idempotencyKey } : {}),
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  return { status: res.status, body: (await res.json()) as any };
}

export const get = async (path: string) => (await call('GET', path)).body;

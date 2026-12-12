import 'dotenv/config';

/** Shared HTTP helpers for the test scripts. Set API_KEY when the server runs with API_KEYS. */
export const BASE = process.env.BASE_URL ?? `http://localhost:${process.env.PORT ?? 3000}`;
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

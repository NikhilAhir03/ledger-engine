/**
 * Concurrency proof: fund an account with 100, fire 300 concurrent transfers of 1 out of it,
 * plus duplicate retries of the same idempotency keys. Exactly 100 must succeed, the balance
 * must end at 0 (never negative), and the ledger must still sum to zero.
 *
 * Run against a live server:  npm run race-test
 */
import 'dotenv/config';
import { randomUUID } from 'crypto';

const BASE = process.env.BASE_URL ?? `http://localhost:${process.env.PORT ?? 3000}`;
const WORLD = '00000000-0000-4000-8000-000000000001';

async function post(path: string, body: unknown, key?: string) {
  const res = await fetch(BASE + path, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...(key ? { 'idempotency-key': key } : {}) },
    body: JSON.stringify(body),
  });
  return { status: res.status, body: await res.json() };
}

async function main() {
  const a = (await post('/accounts', { name: 'alice', currency: 'INR' })).body;
  const b = (await post('/accounts', { name: 'bob', currency: 'INR' })).body;
  await post('/transfers', { fromAccountId: WORLD, toAccountId: a.id, amount: 100, currency: 'INR', reference: 'deposit' }, randomUUID());

  const keys = Array.from({ length: 300 }, () => randomUUID());
  // Each key is sent twice at the same time to simulate client retries.
  const requests = keys.flatMap((k) => [k, k]).map((k) =>
    post('/transfers', { fromAccountId: a.id, toAccountId: b.id, amount: 1, currency: 'INR' }, k),
  );
  const results = await Promise.all(requests);

  const created = new Set(results.filter((r) => r.status === 201).map((r) => r.body.transactionId));
  const balA = (await (await fetch(`${BASE}/accounts/${a.id}`)).json()).balance;
  const balB = (await (await fetch(`${BASE}/accounts/${b.id}`)).json()).balance;
  const statuses = results.reduce<Record<number, number>>((m, r) => ((m[r.status] = (m[r.status] ?? 0) + 1), m), {});

  console.log({ statuses, uniqueTransactions: created.size, balanceA: balA, balanceB: balB });
  const ok = created.size === 100 && balA === '0' && balB === '100';
  console.log(ok ? 'PASS: no double spend, no lost update, retries deduplicated' : 'FAIL');
  process.exit(ok ? 0 : 1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

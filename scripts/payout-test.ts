/**
 * End-to-end test of the payout saga against a running server:  npm run payout-test
 * Uses the same .env as the server, so PAYOUT_MAX_ATTEMPTS matches on both sides.
 */
import 'dotenv/config';
import { randomUUID } from 'crypto';

const BASE = process.env.BASE_URL ?? `http://localhost:${process.env.PORT ?? 3000}`;
const WORLD = '00000000-0000-4000-8000-000000000001';
const CLEARING = '00000000-0000-4000-8000-000000000002';
const MAX_ATTEMPTS = Number(process.env.PAYOUT_MAX_ATTEMPTS ?? 5);

async function call(method: string, path: string, body?: unknown, key?: string) {
  const res = await fetch(BASE + path, {
    method,
    headers: { 'content-type': 'application/json', ...(key ? { 'idempotency-key': key } : {}) },
    body: body ? JSON.stringify(body) : undefined,
  });
  return { status: res.status, body: await res.json() };
}

let failures = 0;
function check(name: string, ok: boolean, detail?: unknown) {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${ok ? '' : '  ' + JSON.stringify(detail)}`);
  if (!ok) failures++;
}

async function main() {
  const alice = (await call('POST', '/accounts', { name: 'alice', currency: 'INR' })).body;
  await call('POST', '/transfers', { fromAccountId: WORLD, toAccountId: alice.id, amount: 10_000, currency: 'INR' }, randomUUID());

  const scenarios = [
    { name: 'happy path', destination: 'upi:alice@okbank', amount: 1000, expect: 'SETTLED', calls: 1 },
    { name: 'flaky bank (2 timeouts)', destination: 'upi:flaky@bank', amount: 2000, expect: 'SETTLED', calls: 3 },
    { name: 'bank rejects', destination: 'upi:reject@bank', amount: 3000, expect: 'REVERSED', calls: 1 },
    { name: 'bank down (retries exhausted)', destination: 'upi:down@bank', amount: 500, expect: 'REVERSED', calls: MAX_ATTEMPTS },
    { name: 'lost ack (paid, response lost)', destination: 'upi:lost-ack@bank', amount: 700, expect: 'SETTLED', calls: 2 },
  ];

  const created: Array<{ id: string; key: string; body: unknown; name: string; expect: string; calls: number }> = [];
  for (const s of scenarios) {
    const key = randomUUID();
    const body = { accountId: alice.id, amount: s.amount, currency: 'INR', destination: s.destination };
    const res = await call('POST', '/payouts', body, key);
    check(`${s.name}: accepted with 202`, res.status === 202, res);
    created.push({ ...s, id: res.body.id, key, body });
  }

  // Funds are reserved immediately: 10000 - 7200 = 2800 available.
  const afterReserve = (await call('GET', `/accounts/${alice.id}`)).body.balance;
  check('funds reserved immediately', afterReserve === '2800', afterReserve);

  const tooBig = await call('POST', '/payouts', { accountId: alice.id, amount: 1_000_000, currency: 'INR', destination: 'upi:x' }, randomUUID());
  check('payout above balance rejected synchronously (422)', tooBig.status === 422, tooBig);

  const retry = await call('POST', '/payouts', created[0].body, created[0].key);
  check('client retry with same Idempotency-Key returns the same payout', retry.body.id === created[0].id && retry.body.replayed === true, retry);

  // Wait for the saga to finish every payout.
  const deadline = Date.now() + 90_000;
  let payouts: any[] = [];
  while (Date.now() < deadline) {
    payouts = await Promise.all(created.map(async (p) => (await call('GET', `/payouts/${p.id}`)).body));
    if (payouts.every((p) => p.status !== 'RESERVED')) break;
    await new Promise((r) => setTimeout(r, 200));
  }

  for (const [i, s] of created.entries()) {
    const p = payouts[i];
    const bank = (await call('GET', `/fake-bank/payments/${s.id}`)).body;
    check(`${s.name}: ${s.expect}`, p.status === s.expect, { status: p.status, reason: p.failure_reason });
    check(`${s.name}: bank called ${s.calls}x, paid ${s.expect === 'SETTLED' ? 1 : 0}x`,
      bank.calls === s.calls && bank.timesPaid === (s.expect === 'SETTLED' ? 1 : 0), bank);
  }
  check('exhausted payout carries the reason', /retries exhausted/.test(payouts[3].failure_reason ?? ''), payouts[3]);

  // Regression: concurrent payouts of ONE account used to deadlock on the account row.
  const burst = await Promise.all(Array.from({ length: 20 }, () =>
    call('POST', '/payouts', { accountId: alice.id, amount: 10, currency: 'INR', destination: 'upi:alice@okbank' }, randomUUID())));
  check('20 concurrent payouts of one account are all accepted', burst.every((r) => r.status === 202), burst.map((r) => r.status));
  const burstDeadline = Date.now() + 60_000;
  let burstDone = false;
  while (!burstDone && Date.now() < burstDeadline) {
    const states = await Promise.all(burst.map(async (r) => (await call('GET', `/payouts/${r.body.id}`)).body.status));
    burstDone = states.every((s) => s === 'SETTLED');
    if (!burstDone) await new Promise((r) => setTimeout(r, 200));
  }
  check('all 20 concurrent payouts settled', burstDone);

  const final = (await call('GET', `/accounts/${alice.id}`)).body.balance;
  check('alice = 10000 - settled (1000 + 2000 + 700) - burst (20 x 10) = 6100', final === '6100', final);
  // Every payout of this test is finished, so none of its money may still sit in clearing.
  const stuck = (await call('GET', `/accounts/${CLEARING}/entries`)).body
    .filter((e: any) => created.some((p) => String(e.reference).includes(p.id)))
    .reduce((sum: bigint, e: any) => sum + BigInt(e.amount), 0n);
  check('nothing from these payouts left in the clearing account', stuck === 0n, stuck.toString());

  console.log(failures === 0 ? '\nALL PASSED' : `\n${failures} FAILED`);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

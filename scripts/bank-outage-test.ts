/**
 * Bank outage test (needs the bank as a separate service, i.e. the API started with BANK_URL):
 *
 *   BANK_STOP_CMD="docker compose --profile app stop bank" \
 *   BANK_START_CMD="docker compose --profile app start bank" npm run bank-outage-test
 *
 * Stops the bank, starts a payout, and checks that the money is neither lost nor refunded
 * blindly: after the retries are used up and the bank still cannot be asked, the payout is
 * parked for a person. When the bank is back, an operator retry settles it, paid exactly once.
 */
import { exec } from 'child_process';
import { randomUUID } from 'crypto';
import { call, get } from './lib/api';

const WORLD = '00000000-0000-4000-8000-000000000001';
const stopCmd = process.env.BANK_STOP_CMD;
const startCmd = process.env.BANK_START_CMD;

let failures = 0;
function check(name: string, ok: boolean, detail?: unknown) {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${ok ? '' : '  ' + JSON.stringify(detail)}`);
  if (!ok) failures++;
}

/** Runs a shell command without blocking this process (so its HTTP connections stay alive and healthy). */
function run(command: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const child = exec(command, (err) => (err ? reject(err) : resolve()));
    child.stdout?.pipe(process.stdout);
    child.stderr?.pipe(process.stderr);
  });
}

async function until<T>(fn: () => Promise<T>, good: (v: T) => boolean, timeoutMs: number): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      const value = await fn();
      if (good(value) || Date.now() > deadline) return value;
    } catch (err) {
      if (Date.now() > deadline) throw err; // e.g. a connection that was closed while we waited
    }
    await new Promise((r) => setTimeout(r, 300));
  }
}

async function main() {
  if (!stopCmd || !startCmd) throw new Error('set BANK_STOP_CMD and BANK_START_CMD');
  const alice = (await call('POST', '/accounts', { name: 'outage-alice', currency: 'INR' })).body;
  await call('POST', '/transfers', { fromAccountId: WORLD, toAccountId: alice.id, amount: 5000, currency: 'INR' }, randomUUID());

  await run(stopCmd);
  let bankIsDown = true;
  try {
    const created = await call('POST', '/payouts', { accountId: alice.id, amount: 1200, currency: 'INR', destination: 'upi:alice@okbank' }, randomUUID());
    check('payout is accepted while the bank is down (202): the API does not depend on the bank', created.status === 202, created);
    const id = created.body.id;

    const parked = await until(() => get(`/payouts/${id}`), (p) => /manual reconciliation/.test(p.failure_reason ?? ''), 180_000);
    check('after the retries the payout is parked for manual reconciliation, still RESERVED',
      parked.status === 'RESERVED' && /manual reconciliation/.test(parked.failure_reason ?? ''), parked);
    check('the money was not refunded blindly: still reserved', (await get(`/accounts/${alice.id}`)).balance === '3800');
    check('the bank was never reached', (await get(`/fake-bank/payments/${id}`)).timesPaid === 0);

    await run(startCmd);
    bankIsDown = false;
    const retried = await until(() => call('POST', `/payouts/${id}/retry`), (r) => r.status === 200 || r.status === 409, 10_000);
    check('an operator hands the payout back to the worker', retried.status === 200, retried);
    // The bank may need a moment to accept connections again; an operator can simply retry again.
    const settled = await until(async () => {
      const p = await get(`/payouts/${id}`);
      if (p.status === 'RESERVED' && /manual reconciliation/.test(p.failure_reason ?? '')) await call('POST', `/payouts/${id}/retry`);
      return p;
    }, (p) => p.status === 'SETTLED', 120_000);
    check('the payout settles once the bank is back', settled.status === 'SETTLED', settled);
    const seen = await get(`/fake-bank/payments/${id}`);
    check('the bank paid it exactly once', seen.timesPaid === 1, seen);
    check('balance is final: 5000 - 1200', (await get(`/accounts/${alice.id}`)).balance === '3800');
    check('a settled payout cannot be retried (409)', (await call('POST', `/payouts/${id}/retry`)).status === 409);
  } finally {
    if (bankIsDown) await run(startCmd);
  }
  console.log(failures === 0 ? '\nALL PASSED' : `\n${failures} FAILED`);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

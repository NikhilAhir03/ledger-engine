/**
 * End-to-end test of the read side (CQRS) against a running server:  npm run projection-test
 *
 *  1. writes transfers and payouts through the API
 *  2. waits until the events travelled outbox -> Kafka -> consumer, then compares read model and ledger
 *  3. forces every event to be published a second time and proves nothing changes (idempotent consumer)
 *  4. drops the read models and rebuilds them from the event log
 *
 * Without Kafka (KAFKA_ENABLED=false) steps 2 and 3 are skipped; set REQUIRE_KAFKA=true to make that a failure.
 */
import 'dotenv/config';
import 'reflect-metadata';
import { randomUUID } from 'crypto';
import { DbService } from '../src/db/db.service';
import { ProjectionService } from '../src/projections/projection.service';

const BASE = process.env.BASE_URL ?? `http://localhost:${process.env.PORT ?? 3000}`;
const WORLD = '00000000-0000-4000-8000-000000000001';

async function call(method: string, path: string, body?: unknown, key?: string) {
  const res = await fetch(BASE + path, {
    method,
    headers: { 'content-type': 'application/json', ...(key ? { 'idempotency-key': key } : {}) },
    body: body ? JSON.stringify(body) : undefined,
  });
  return { status: res.status, body: await res.json() };
}
const get = async (path: string) => (await call('GET', path)).body;

let failures = 0;
function check(name: string, ok: boolean, detail?: unknown) {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${ok ? '' : '  ' + JSON.stringify(detail)}`);
  if (!ok) failures++;
}

async function waitFor<T>(what: string, fn: () => Promise<T | undefined | false>, timeoutMs = 90_000): Promise<T | undefined> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = await fn();
    if (value) return value;
    await new Promise((r) => setTimeout(r, 250));
  }
  check(`timed out waiting for ${what}`, false, await get('/read/status'));
  return undefined;
}

const caughtUp = () =>
  waitFor('the read side to catch up', async () => {
    const s = await get('/read/status');
    return s.unpublishedEvents === 0 && s.pendingEvents === 0 ? s : undefined;
  });

async function main() {
  const db = new DbService();
  const kafka = (await get('/read/status')).kafkaEnabled as boolean;
  if (!kafka && process.env.REQUIRE_KAFKA === 'true') check('Kafka is enabled on the server', false);

  // 1. Write side
  const alice = (await call('POST', '/accounts', { name: 'alice', currency: 'INR' })).body;
  const bob = (await call('POST', '/accounts', { name: 'bob', currency: 'INR' })).body;
  await call('POST', '/transfers', { fromAccountId: WORLD, toAccountId: alice.id, amount: 5000, currency: 'INR' }, randomUUID());
  await Promise.all(
    Array.from({ length: 20 }, () =>
      call('POST', '/transfers', { fromAccountId: alice.id, toAccountId: bob.id, amount: 100, currency: 'INR' }, randomUUID()),
    ),
  );
  const settled = (await call('POST', '/payouts', { accountId: bob.id, amount: 500, currency: 'INR', destination: 'upi:bob@okbank' }, randomUUID())).body;
  const rejected = (await call('POST', '/payouts', { accountId: bob.id, amount: 300, currency: 'INR', destination: 'upi:reject@bank' }, randomUUID())).body;
  await waitFor('payouts to finish', async () => {
    const [a, b] = await Promise.all([get(`/payouts/${settled.id}`), get(`/payouts/${rejected.id}`)]);
    return a.status === 'SETTLED' && b.status === 'REVERSED';
  });
  check('write side: alice = 3000, bob = 1500',
    (await get(`/accounts/${alice.id}`)).balance === '3000' && (await get(`/accounts/${bob.id}`)).balance === '1500');

  const snapshot = async () => ({
    alice: await get(`/read/accounts/${alice.id}/summary`),
    bob: await get(`/read/accounts/${bob.id}/summary`),
    bobDaily: await get(`/read/accounts/${bob.id}/daily`),
  });
  const core = (s: any) => JSON.stringify([s.alice.balance, s.alice.entry_count, s.bob.balance, s.bob.credits_total, s.bob.debits_total, s.bob.entry_count, s.bobDaily]);

  const verify = async (label: string) => {
    const s = await snapshot();
    const status = await get('/read/status');
    check(`${label}: read balances equal ledger balances (alice 3000, bob 1500)`, s.alice.balance === '3000' && s.bob.balance === '1500', s);
    // bob: 20 credits of 100 + reversal credit 300 = 2300; reserve debits 500 + 300 = 800; 23 entries
    check(`${label}: bob totals (credits 2300, debits 800, 23 entries)`,
      s.bob.credits_total === '2300' && s.bob.debits_total === '800' && s.bob.entry_count === 23, s.bob);
    const daily = (s.bobDaily as any[]).reduce((t, d) => ({ c: t.c + Number(d.credits), d: t.d + Number(d.debits), n: t.n + d.entry_count }), { c: 0, d: 0, n: 0 });
    check(`${label}: daily statement adds up to the same totals`, daily.c === 2300 && daily.d === 800 && daily.n === 23, s.bobDaily);
    check(`${label}: every account in the read model matches the ledger`, status.mismatchedAccounts === 0, status);
    return s;
  };

  let before: any;
  if (kafka) {
    // 2. Events must arrive through Kafka
    await caughtUp();
    before = await verify('via Kafka');

    // 3. Publish every event a second time; the consumer must skip all of them
    const stats = (await get('/read/status')).consumer;
    const { rowCount: republished } = await db.query(`UPDATE outbox SET published_at = NULL WHERE topic = 'ledger.events'`);
    await waitFor('duplicates to be consumed', async () => {
      const s = await get('/read/status');
      return s.unpublishedEvents === 0 && s.consumer.duplicate >= stats.duplicate + republished!;
    });
    const after = await snapshot();
    const now = (await get('/read/status')).consumer;
    check(`redelivered ${republished} events: all skipped as duplicates, none applied twice`,
      now.duplicate >= stats.duplicate + republished! && now.applied === stats.applied, { stats, now });
    check('redelivery left the read model unchanged', core(after) === core(before), { before, after });
  } else {
    console.log('SKIP  Kafka steps (server runs with KAFKA_ENABLED=false)');
  }

  // 4. Rebuild from the event log
  const rebuilt = await new ProjectionService(db).rebuild();
  check(`rebuild replayed ${rebuilt.events} events`, rebuilt.events > 0 && rebuilt.applied > 0, rebuilt);
  const afterRebuild = await verify('after rebuild');
  if (before) check('rebuild produced exactly the same read model as live consumption', core(afterRebuild) === core(before), { before, afterRebuild });

  await db.onModuleDestroy();
  console.log(failures === 0 ? '\nALL PASSED' : `\n${failures} FAILED`);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

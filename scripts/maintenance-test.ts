/**
 * Tests the retention cleanup against a running server:  npm run maintenance-test
 *
 * Ages a few rows directly in the database, runs the cleanup and checks that exactly the
 * right rows are gone, that the event log is untouched, and that a very late retry of an
 * already executed request is refused instead of moving the money a second time.
 */
import 'reflect-metadata';
import { randomUUID } from 'crypto';
import { DbService } from '../src/db/db.service';
import { MaintenanceService } from '../src/maintenance/maintenance.service';
import { ProjectionService } from '../src/projections/projection.service';
import { call, get } from './lib/api';

const WORLD = '00000000-0000-4000-8000-000000000001';

let failures = 0;
function check(name: string, ok: boolean, detail?: unknown) {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${ok ? '' : '  ' + JSON.stringify(detail)}`);
  if (!ok) failures++;
}

async function main() {
  const db = new DbService();
  const count = async (sql: string, params: unknown[] = []) => (await db.query(sql, params)).rows[0].n as number;

  const alice = (await call('POST', '/accounts', { name: 'alice', currency: 'INR' })).body;
  const oldKey = randomUUID();
  const freshKey = randomUUID();
  const transfer = { fromAccountId: WORLD, toAccountId: alice.id, amount: 500, currency: 'INR' };
  const first = await call('POST', '/transfers', transfer, oldKey);
  await call('POST', '/transfers', transfer, freshKey);
  const payoutKey = randomUUID();
  const payout = { accountId: alice.id, amount: 100, currency: 'INR', destination: 'upi:alice@okbank' };
  const firstPayout = await call('POST', '/payouts', payout, payoutKey);
  check('setup: two transfers and one payout accepted', first.status === 201 && firstPayout.status === 202);

  // Wait until the payout is finished and all of its events were published; only published
  // events may be aged (an event that was never published must never be deleted).
  const kafka = (await get('/read/status')).kafkaEnabled as boolean;
  const deadline = Date.now() + 60_000;
  for (;;) {
    const settled = (await get(`/payouts/${firstPayout.body.id}`)).status === 'SETTLED';
    const published = !kafka || (await get('/read/status')).unpublishedEvents === 0;
    if ((settled && published) || Date.now() > deadline) {
      check('setup: payout settled and its events published', settled && published);
      break;
    }
    await new Promise((r) => setTimeout(r, 200));
  }

  // Make the first transfer and the payout look three days old, and their events 30 days old.
  await db.query(`UPDATE idempotency_keys SET created_at = now() - interval '3 days' WHERE key = ANY($1)`, [[oldKey, payoutKey]]);
  await db.query(
    `UPDATE outbox SET published_at = now() - interval '30 days'
      WHERE aggregate_id = ANY($1)`, [[first.body.transactionId, firstPayout.body.id]]);
  const ledgerEventsBefore = await count(`SELECT count(*)::int AS n FROM outbox WHERE event_type = 'ledger.posted'`);

  const deleted = await new MaintenanceService(db).run();
  check('cleanup removed the two expired idempotency keys', deleted?.idempotencyKeys === 2, deleted);
  check('expired keys are gone, the fresh key is kept',
    (await count(`SELECT count(*)::int AS n FROM idempotency_keys WHERE key = ANY($1)`, [[oldKey, payoutKey]])) === 0 &&
    (await count(`SELECT count(*)::int AS n FROM idempotency_keys WHERE key = $1`, [freshKey])) === 1);
  check('cleanup removed the three old business events (transfer.completed, payout.reserved, payout.settled)', deleted?.outboxEvents === 3, deleted);
  check('no old business event of these requests is left in the outbox',
    (await count(`SELECT count(*)::int AS n FROM outbox WHERE aggregate_id = ANY($1) AND event_type <> 'ledger.posted'`,
      [[first.body.transactionId, firstPayout.body.id]])) === 0);
  check('the event log (ledger.posted) is untouched',
    (await count(`SELECT count(*)::int AS n FROM outbox WHERE event_type = 'ledger.posted'`)) === ledgerEventsBefore);

  // A retry that arrives after its key expired must not execute again.
  const balanceBefore = (await get(`/accounts/${alice.id}`)).balance;
  const lateTransfer = await call('POST', '/transfers', transfer, oldKey);
  const latePayout = await call('POST', '/payouts', payout, payoutKey);
  check('late retry of the transfer is refused with 409', lateTransfer.status === 409, lateTransfer);
  check('late retry of the payout is refused with 409', latePayout.status === 409, latePayout);
  check('the late retries moved no money', (await get(`/accounts/${alice.id}`)).balance === balanceBefore);
  const replay = await call('POST', '/transfers', transfer, freshKey);
  check('a retry inside the retention window is still replayed', replay.status === 201 && replay.body.replayed === true, replay);

  // The read models can still be rebuilt after events were pruned.
  await new ProjectionService(db).rebuild();
  check('read models rebuilt after the cleanup still match the ledger', (await get('/read/status')).mismatchedAccounts === 0);

  await db.onModuleDestroy();
  console.log(failures === 0 ? '\nALL PASSED' : `\n${failures} FAILED`);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

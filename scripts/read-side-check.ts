/**
 * Waits until every event has travelled outbox -> Kafka -> consumer, then checks that the
 * read model equals the ledger for every account:  npm run read-side-check
 * Works with any number of API replicas (it only uses figures that come from the database).
 */
import { get } from './lib/api';

async function main() {
  const deadline = Date.now() + 120_000;
  let s = await get('/read/status');
  while ((s.unpublishedEvents > 0 || s.pendingEvents > 0) && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 500));
    s = await get('/read/status');
  }
  const ok = s.kafkaEnabled === true && s.unpublishedEvents === 0 && s.pendingEvents === 0 && s.mismatchedAccounts === 0;
  console.log(`${ok ? 'PASS' : 'FAIL'}  all events published and consumed, read model equals the ledger  ${JSON.stringify({
    unpublishedEvents: s.unpublishedEvents, pendingEvents: s.pendingEvents, mismatchedAccounts: s.mismatchedAccounts,
  })}`);
  process.exit(ok ? 0 : 1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

/**
 * Crash-recovery test:  npm run build && npm run crash-test
 *
 * Starts the API itself, puts it under load (transfers and payouts with client retries),
 * and kills it with SIGKILL several times: no graceful shutdown, mid-transaction, mid bank
 * call, mid Kafka batch. After the last restart it checks that nothing was lost, nothing
 * happened twice and nothing is stuck.
 *
 * Stop any other running API instance first (the test needs the port for itself).
 */
import 'dotenv/config';
import 'reflect-metadata';
import { ChildProcess, spawn } from 'child_process';
import { randomUUID } from 'crypto';
import { createWriteStream } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import { DbService } from '../src/db/db.service';

const PORT = Number(process.env.PORT ?? 3000);
const BASE = `http://localhost:${PORT}`;
const WORLD = '00000000-0000-4000-8000-000000000001';
const KILLS = Number(process.env.CRASH_TEST_KILLS ?? 3);
const FUNDING = 1_000_000;
const PAYOUT_AMOUNT = 10;
const DESTINATIONS = ['upi:ok@bank', 'upi:flaky@bank', 'upi:reject@bank', 'upi:lost-ack@bank'];
const LOG_FILE = join(tmpdir(), 'ledger-crash-test-server.log');

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

let failures = 0;
function check(name: string, ok: boolean, detail?: unknown) {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${ok ? '' : '  ' + JSON.stringify(detail)}`);
  if (!ok) failures++;
}

let server: ChildProcess | undefined;
const log = createWriteStream(LOG_FILE);

async function startServer() {
  server = spawn(process.execPath, ['dist/main.js'], {
    cwd: join(__dirname, '..'),
    env: {
      ...process.env,
      PORT: String(PORT),
      PAYOUT_MAX_ATTEMPTS: '8',
      PAYOUT_BACKOFF_BASE_MS: '100',
      PAYOUT_LEASE_SECONDS: '2',        // a payout claimed by a killed worker is retried after 2s
      PAYOUT_BANK_TIMEOUT_MS: '1000',
      KAFKA_SESSION_TIMEOUT_MS: '6000', // the consumer group forgets a killed consumer after 6s
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  server.stdout!.pipe(log, { end: false });
  server.stderr!.pipe(log, { end: false });
  for (let i = 0; i < 150; i++) {
    try {
      if ((await fetch(`${BASE}/health/ready`, { signal: AbortSignal.timeout(1000) })).ok) return;
    } catch { /* not up yet */ }
    await sleep(100);
  }
  throw new Error(`API did not start, see ${LOG_FILE}`);
}

async function killServer() {
  const proc = server!;
  const exited = new Promise((r) => proc.once('exit', r));
  proc.kill('SIGKILL');
  await exited;
}

/** Keys of requests that failed at least once because the server died. */
const interrupted = new Set<string>();

/** A client that never gives up: same Idempotency-Key until the server answers. */
async function reliablePost(path: string, body: unknown, key: string) {
  for (;;) {
    try {
      const res = await fetch(BASE + path, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'idempotency-key': key },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(5000),
      });
      if (res.status === 201 || res.status === 202) return (await res.json()) as any;
      if (res.status === 422) throw Object.assign(new Error(`unexpected 422: ${await res.text()}`), { fatal: true });
      // 409 (first attempt still in progress) and 5xx: retry
    } catch (err) {
      if ((err as any).fatal) throw err;
      // connection refused / reset / timeout because the server was killed: retry with the same key
      interrupted.add(key);
    }
    await sleep(100);
  }
}

async function main() {
  const db = new DbService();
  const portBusy = () => fetch(`${BASE}/health/live`, { signal: AbortSignal.timeout(1000) }).then(() => true, () => false);
  for (let i = 0; i < 10 && (await portBusy()); i++) await sleep(500); // give a stopping instance time to exit
  if (await portBusy()) throw new Error(`something is already listening on port ${PORT}; stop it first`);

  await startServer();
  const payer = await reliablePost('/accounts', { name: 'crash-payer', currency: 'INR' }, randomUUID());
  const receiver = await reliablePost('/accounts', { name: 'crash-receiver', currency: 'INR' }, randomUUID());
  await reliablePost('/transfers', { fromAccountId: WORLD, toAccountId: payer.id, amount: FUNDING, currency: 'INR' }, randomUUID());

  // Load: 10 transfer clients and 4 payout clients, each doing one operation after another.
  let stop = false;
  let transfers = 0;
  const payouts: Array<{ id: string; destination: string }> = [];
  const transferClient = async () => {
    while (!stop) {
      await reliablePost('/transfers', { fromAccountId: payer.id, toAccountId: receiver.id, amount: 1, currency: 'INR' }, randomUUID());
      transfers++;
    }
  };
  const payoutClient = async (n: number) => {
    for (let i = n; !stop; i++) {
      const destination = DESTINATIONS[i % DESTINATIONS.length];
      const p = await reliablePost('/payouts', { accountId: payer.id, amount: PAYOUT_AMOUNT, currency: 'INR', destination }, randomUUID());
      payouts.push({ id: p.id, destination });
      await sleep(20);
    }
  };
  const clients = [...Array.from({ length: 10 }, transferClient), ...Array.from({ length: 4 }, (_, n) => payoutClient(n))];

  for (let i = 1; i <= KILLS; i++) {
    await sleep(2500);
    await killServer();
    console.log(`      kill -9 #${i} after ${transfers} transfers and ${payouts.length} payouts`);
    await sleep(300);
    await startServer();
  }
  await sleep(2500);
  stop = true;
  await Promise.all(clients);
  console.log(`      load finished: ${transfers} transfers, ${payouts.length} payouts, ${interrupted.size} requests were interrupted by a crash and retried`);
  check('the load was substantial and the crashes interrupted in-flight requests', transfers > 200 && payouts.length > 20 && interrupted.size > 0,
    { transfers, payouts: payouts.length, interrupted: interrupted.size });

  // Wait until the system is quiet: every payout finished, outbox drained, read side caught up.
  const status = async () => (await (await fetch(`${BASE}/read/status`)).json()) as any;
  const kafka = (await status()).kafkaEnabled as boolean;
  if (!kafka && process.env.REQUIRE_KAFKA === 'true') check('Kafka is enabled on the server', false);
  const deadline = Date.now() + 120_000;
  let reserved = -1;
  let s: any;
  while (Date.now() < deadline) {
    reserved = (await db.query(`SELECT count(*)::int AS n FROM payouts WHERE account_id = $1 AND status = 'RESERVED'`, [payer.id])).rows[0].n;
    s = await status();
    if (reserved === 0 && (!kafka || (s.unpublishedEvents === 0 && s.pendingEvents === 0))) break;
    await sleep(500);
  }

  const one = async (sql: string, params: unknown[] = []) => (await db.query(sql, params)).rows[0];

  check('no payout is stuck in RESERVED', reserved === 0, reserved);

  const settled = (await one(`SELECT count(*)::int AS n FROM payouts WHERE account_id = $1 AND status = 'SETTLED'`, [payer.id])).n;
  const total = (await one(`SELECT count(*)::int AS n FROM payouts WHERE account_id = $1`, [payer.id])).n;
  check('every acknowledged payout exists exactly once', total === payouts.length, { total, acknowledged: payouts.length });

  const transferRows = (await one(
    `SELECT count(*)::int AS n FROM entries e JOIN transactions t ON t.id = e.transaction_id
      WHERE e.account_id = $1 AND t.idempotency_key LIKE 'transfer:%'`, [receiver.id])).n;
  check('every acknowledged transfer was applied exactly once', transferRows === transfers, { applied: transferRows, acknowledged: transfers });

  const payerBalance = (await one(`SELECT balance::text AS b FROM accounts WHERE id = $1`, [payer.id])).b;
  const receiverBalance = (await one(`SELECT balance::text AS b FROM accounts WHERE id = $1`, [receiver.id])).b;
  const expectedPayer = String(FUNDING - transfers - PAYOUT_AMOUNT * settled);
  check(`payer balance = funding - transfers - settled payouts (${expectedPayer})`, payerBalance === expectedPayer, payerBalance);
  check(`receiver balance = number of transfers (${transfers})`, receiverBalance === String(transfers), receiverBalance);

  check('books balance: all entries sum to zero', (await one(`SELECT COALESCE(sum(amount), 0)::text AS s FROM entries`)).s === '0');
  check('every stored balance equals the sum of its entries', (await one(
    `SELECT count(*)::int AS n FROM accounts a
      WHERE a.balance <> COALESCE((SELECT sum(amount) FROM entries e WHERE e.account_id = a.id), 0)`)).n === 0);

  const wrong = (await one(
    `SELECT count(*)::int AS n FROM payouts p
      WHERE p.account_id = $1
        AND (p.status = 'SETTLED') <> EXISTS (SELECT 1 FROM fake_bank_payments b WHERE b.payout_id = p.id)`, [payer.id])).n;
  check('bank and ledger agree: settled payouts were paid once, reversed payouts were never paid', wrong === 0, wrong);

  const byDestination = (await db.query(
    `SELECT destination, status, count(*)::int AS n FROM payouts WHERE account_id = $1 GROUP BY 1, 2 ORDER BY 1, 2`, [payer.id])).rows;
  const statusOf = (d: string) => byDestination.filter((r) => r.destination === d).map((r) => r.status).join(',');
  check('payouts the bank accepts are SETTLED, payouts it rejects are REVERSED',
    statusOf('upi:ok@bank') === 'SETTLED' && statusOf('upi:lost-ack@bank') === 'SETTLED' && statusOf('upi:reject@bank') === 'REVERSED', byDestination);

  const leftInClearing = (await one(
    `SELECT COALESCE(sum(e.amount), 0)::text AS s FROM entries e JOIN transactions t ON t.id = e.transaction_id
      WHERE e.account_id = '00000000-0000-4000-8000-000000000002'
        AND t.reference LIKE 'payout:%' AND split_part(t.reference, ':', 2)::uuid IN (SELECT id FROM payouts WHERE account_id = $1)`, [payer.id])).s;
  check('nothing from these payouts is left in the clearing account', leftInClearing === '0', leftInClearing);

  if (kafka) {
    check('no event was lost: outbox fully published and consumed', s.unpublishedEvents === 0 && s.pendingEvents === 0, s);
    check('read model equals the ledger for every account', s.mismatchedAccounts === 0, s);
    const read = (await (await fetch(`${BASE}/read/accounts/${payer.id}/summary`)).json()) as any;
    check('read model shows the same payer balance', read.balance === payerBalance, read);
  } else {
    console.log('SKIP  Kafka checks (KAFKA_ENABLED=false)');
  }

  await killServer();
  await db.onModuleDestroy();
  log.end();
  console.log(failures === 0 ? '\nALL PASSED' : `\n${failures} FAILED (server log: ${LOG_FILE})`);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch(async (err) => {
  console.error(err);
  server?.kill('SIGKILL');
  process.exit(1);
});

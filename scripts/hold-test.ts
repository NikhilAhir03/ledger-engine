/**
 * Acceptance test for payment holds:  npm run build && npm run migrate && npm run hold-test
 *
 * Starts two API replicas of its own (ports 3195 and 3196) on one database, because most of what
 * can go wrong with a hold goes wrong between two requests, two replicas, or a request and the
 * expiry worker. Every check names the requirement it belongs to, and the last lines add them up.
 *
 * REQUIRE_KAFKA=true runs the replicas with Kafka and also checks the read model that the live
 * event stream produced, before anything is rebuilt. CI sets it.
 */
import 'dotenv/config';
import 'reflect-metadata';
import { ChildProcess, spawn } from 'child_process';
import { randomUUID } from 'crypto';
import { Partitioners } from 'kafkajs';
import { join } from 'path';
import { DbService } from '../src/db/db.service';
import { EVENTS_TOPIC, KafkaService } from '../src/kafka/kafka.service';
import { MaintenanceService } from '../src/maintenance/maintenance.service';
import { PROJECTION_CONSUMER, ProjectionService } from '../src/projections/projection.service';

const WORLD = '00000000-0000-4000-8000-000000000001';
const KEYS = { admin: 'root-secret', payer: 'payer-secret', shop: 'shop-secret', other: 'other-secret' };
const KAFKA = process.env.REQUIRE_KAFKA === 'true';
const DAY = 86_400;

type Who = keyof typeof KEYS;
interface Answer { status: number; body: any }

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const range = (n: number) => Array.from({ length: n }, (_, i) => i);
const statuses = (answers: Answer[]) =>
  answers.reduce<Record<string, number>>((m, a) => ({ ...m, [a.status]: (m[a.status] ?? 0) + 1 }), {});

// ---------------------------------------------------------------- results

const results = new Map<string, { title: string; passed: number; failed: number }>();
let current = 'R0';

function check(name: string, ok: boolean, detail?: unknown) {
  const r = results.get(current)!;
  if (ok) r.passed++;
  else r.failed++;
  console.log(`${ok ? 'PASS' : 'FAIL'}  [${current}] ${name}${ok || detail === undefined ? '' : '  ' + JSON.stringify(detail)}`);
}

async function requirement(id: string, title: string, run: () => Promise<void>) {
  current = id;
  if (!results.has(id)) results.set(id, { title, passed: 0, failed: 0 });
  try {
    await run();
  } catch (err) {
    check(`the checks could not finish: ${(err as Error).message}`, false);
  }
}

// ---------------------------------------------------------------- two replicas

class Replica {
  private proc?: ChildProcess;
  constructor(readonly port: number) {}

  get base() {
    return `http://127.0.0.1:${this.port}`;
  }

  async start(env: Record<string, string>) {
    const busy = await fetch(`${this.base}/health/live`, { signal: AbortSignal.timeout(1000) }).then(() => true, () => false);
    if (busy) throw new Error(`something is already listening on port ${this.port}; stop it first`);
    const proc = spawn(process.execPath, ['dist/main.js'], {
      cwd: join(__dirname, '..'),
      env: {
        ...process.env,
        PORT: String(this.port),
        API_KEYS: `${KEYS.admin},payer:${KEYS.payer},shop:${KEYS.shop},other:${KEYS.other}`,
        KAFKA_ENABLED: String(KAFKA),
        KAFKA_SESSION_TIMEOUT_MS: '6000',
        OTEL_EXPORTER_OTLP_ENDPOINT: '',
        ...env,
      },
      stdio: 'ignore',
    });
    this.proc = proc;
    for (let i = 0; ; i++) {
      const ready = await fetch(`${this.base}/health/ready`, { signal: AbortSignal.timeout(1000) }).then((r) => r.ok, () => false);
      if (ready && proc.exitCode === null) return;
      if (i > 200 || proc.exitCode !== null) throw new Error(`the API on port ${this.port} did not start (did you run "npm run build"?)`);
      await sleep(100);
    }
  }

  abandon() {
    this.proc?.kill('SIGKILL');
  }

  /** SIGKILL is a crash. SIGTERM lets the replica finish its work and leave the Kafka consumer group. */
  async stop(signal: 'SIGKILL' | 'SIGTERM') {
    const proc = this.proc;
    if (!proc || proc.exitCode !== null || proc.signalCode !== null) return;
    const exited = new Promise((r) => proc.once('exit', r));
    proc.kill(signal);
    const deadline = setTimeout(() => proc.kill('SIGKILL'), 15_000);
    await exited;
    clearTimeout(deadline);
  }
}

const A = new Replica(3195);
const B = new Replica(3196);
// However this test ends, it leaves no replica behind.
process.on('exit', () => [A, B].forEach((r) => r.abandon()));
const db = new DbService();
const sql = async (text: string, params: unknown[] = []) => (await db.query(text, params)).rows as any[];

// ---------------------------------------------------------------- requests

const serverErrors: string[] = [];
let expectFailures = false; // while a check breaks the database on purpose
let turn = 0;

/** Sends to the two replicas in turn, so every flow crosses both of them. */
async function send(who: Who | null, method: string, path: string, body?: unknown, key?: string, to?: Replica): Promise<Answer> {
  const replica = to ?? (turn++ % 2 ? B : A);
  const res = await fetch(replica.base + path, {
    method,
    headers: {
      'content-type': 'application/json',
      ...(who ? { authorization: `Bearer ${KEYS[who]}` } : {}),
      ...(key ? { 'idempotency-key': key } : {}),
    },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(30_000),
  });
  if (res.status >= 500 && !expectFailures) serverErrors.push(`${method} ${path} -> ${res.status}`);
  return { status: res.status, body: (await res.json().catch(() => ({}))) as any };
}

/** What really happened, counted from the answers: compared with metrics, events and the ledger later. */
const accounts = new Set<string>();
const holdIds = new Set<string>();
const done = { created: 0, captured: 0, released: 0 };

async function account(who: Who, currency = 'INR'): Promise<string> {
  const { body } = await send(who, 'POST', '/accounts', { name: `hold-test-${who}`, currency });
  accounts.add(body.id);
  return body.id;
}

const transfer = (from: string, to: string, amount: number, who: Who = 'admin', key: string = randomUUID()) =>
  send(who, 'POST', '/transfers', { fromAccountId: from, toAccountId: to, amount, currency: 'INR' }, key);

async function funded(who: Who, amount: number): Promise<string> {
  const id = await account(who);
  await transfer(WORLD, id, amount);
  return id;
}

async function hold(from: string, to: string, amount: number, extra: object = {}, who: Who = 'admin', key: string = randomUUID(), on?: Replica) {
  const a = await send(who, 'POST', '/holds', { fromAccountId: from, toAccountId: to, amount, currency: 'INR', ...extra }, key, on);
  if (a.status === 201 && !a.body.replayed) {
    holdIds.add(a.body.id);
    done.created++;
  }
  return a;
}

async function capture(id: string, body: object, who: Who = 'admin', key: string = randomUUID(), on?: Replica) {
  const a = await send(who, 'POST', `/holds/${id}/captures`, body, key, on);
  if (a.status === 201 && !a.body.replayed) done.captured++;
  return a;
}

const release = (id: string, who: Who | null = 'admin') => send(who, 'POST', `/holds/${id}/release`);
const readHold = async (id: string) => (await send('admin', 'GET', `/holds/${id}`)).body;

/** "balance/held/available" of an account. */
async function money(id: string): Promise<string> {
  const { body } = await send('admin', 'GET', `/accounts/${id}`);
  return `${body.balance}/${body.held}/${body.available}`;
}

async function waitFor(what: string, fn: () => Promise<boolean>, timeoutMs = 20_000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) return true;
    await sleep(100);
  }
  console.log(`      timed out waiting for ${what}`);
  return false;
}

/** While `run` runs, every write to `table` that matches `condition` fails inside the database. */
async function breaking(table: string, condition: string, run: () => Promise<void>) {
  const drop = () => db.query(`DROP TRIGGER IF EXISTS hold_test_break ON ${table}`);
  await db.query(`CREATE OR REPLACE FUNCTION hold_test_break() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'broken on purpose by hold-test'; END $$`);
  await drop();
  await db.query(`CREATE TRIGGER hold_test_break BEFORE INSERT OR UPDATE ON ${table} FOR EACH ROW WHEN (${condition}) EXECUTE FUNCTION hold_test_break()`);
  try {
    await run();
  } finally {
    await drop();
    await db.query(`DROP FUNCTION IF EXISTS hold_test_break()`);
  }
}

// ---------------------------------------------------------------- R1 to R7: one request at a time

async function r1() {
  const payer = await funded('payer', 1000);
  const shop = await account('shop');

  const h = await hold(payer, shop, 300, { reference: 'order-1', expiresInSeconds: 600 }, 'payer');
  const b = h.body;
  check('POST /holds answers 201 with the documented fields',
    h.status === 201 && /^[0-9a-f-]{36}$/.test(b.id) && b.from_account_id === payer && b.to_account_id === shop && b.amount === '300' &&
    b.captured_amount === '0' && b.currency === 'INR' && b.reference === 'order-1' && b.status === 'ACTIVE' && !!b.expires_at && !!b.created_at, h);
  const lifetime = (x: any) => Math.round((Date.parse(x.expires_at) - Date.parse(x.created_at)) / 1000);
  check('expires_at is created_at plus expiresInSeconds', lifetime(b) === 600, b);
  check('the account shows balance 1000, held 300, available 700', (await money(payer)) === '1000/300/700', await money(payer));
  check('the payee got nothing yet', (await money(shop)) === '0/0/0', await money(shop));
  const entries = (await send('admin', 'GET', `/accounts/${payer}/entries`)).body;
  check('a hold writes no ledger entry (only the deposit is there)', entries.length === 1, entries);
  const read = await send('payer', 'GET', `/holds/${b.id}`);
  check('GET /holds/:id returns the same hold', read.status === 200 && read.body.id === b.id && read.body.amount === '300' && read.body.status === 'ACTIVE', read);

  const week = await hold(payer, shop, 1, {}, 'admin', randomUUID(), A);
  const hour = await hold(payer, shop, 1, {}, 'admin', randomUUID(), B);
  check('a hold lasts 7 days by default', lifetime(week.body) === 7 * DAY, week);
  check('HOLD_DEFAULT_TTL_SECONDS changes the default', lifetime(hour.body) === 3600, hour);
  await release(week.body.id);
  await release(hour.body.id);

  const body = { fromAccountId: payer, toAccountId: shop, amount: 10, currency: 'INR' };
  const bad: Array<[string, object, string | undefined]> = [
    ['no Idempotency-Key', body, undefined],
    ['amount 0', { ...body, amount: 0 }, randomUUID()],
    ['a negative amount', { ...body, amount: -5 }, randomUUID()],
    ['a fractional amount', { ...body, amount: 1.5 }, randomUUID()],
    ['a lifetime of 0', { ...body, expiresInSeconds: 0 }, randomUUID()],
    ['a lifetime over 30 days', { ...body, expiresInSeconds: 30 * DAY + 1 }, randomUUID()],
    ['an unknown field', { ...body, surprise: 1 }, randomUUID()],
  ];
  for (const [name, b2, key] of bad) {
    const a = await send('payer', 'POST', '/holds', b2, key);
    check(`${name} is refused with 400`, a.status === 400, a);
  }
  const usd = await account('shop', 'USD');
  const refused: Array<[string, string, string, number, number]> = [
    ['more than the available amount', payer, shop, 701, 422],
    ['payer and payee are the same account', payer, payer, 10, 422],
    ['the accounts have different currencies', payer, usd, 10, 422],
    ['a system account as payer', WORLD, shop, 10, 422],
    ['a system account as payee', payer, WORLD, 10, 422],
    ['an unknown payee', payer, randomUUID(), 10, 404],
    ['an unknown payer', randomUUID(), shop, 10, 404],
  ];
  for (const [name, from, to, amount, status] of refused) {
    const a = await hold(from, to, amount);
    check(`${name}: refused with ${status}`, a.status === status, a);
  }
  check('the refused requests reserved nothing', (await money(payer)) === '1000/300/700', await money(payer));
}

async function r2() {
  const payer = await funded('payer', 1000);
  const shop = await account('shop');
  const usd = await account('payer', 'USD');
  await send('admin', 'PUT', '/fx-rates/INR/USD', { rate: '0.012' });
  await hold(payer, shop, 700);

  const convert = (amount: number) => send('payer', 'POST', '/fx-transfers', { fromAccountId: payer, toAccountId: usd, amount }, randomUUID());
  const payout = (amount: number) =>
    send('payer', 'POST', '/payouts', { accountId: payer, amount, currency: 'INR', destination: 'upi:ok@bank' }, randomUUID());

  check('a transfer cannot spend held money (422)', (await transfer(payer, shop, 301, 'payer')).status === 422);
  check('a conversion cannot spend held money (422)', (await convert(301)).status === 422);
  check('a payout cannot spend held money (422)', (await payout(301)).status === 422);
  check('a second hold cannot reserve held money (422)', (await hold(payer, shop, 301, {}, 'payer')).status === 422);
  check('nothing changed', (await money(payer)) === '1000/700/300', await money(payer));

  const spent = [await transfer(payer, shop, 100, 'payer'), await convert(100), await payout(100)];
  check('a transfer, a conversion and a payout can spend the available part', spent.map((a) => a.status).join() === '201,201,202', spent);
  check('now nothing is available', (await money(payer)) === '700/700/0', await money(payer));
  check('one paisa more is refused (422)', (await transfer(payer, shop, 1, 'payer')).status === 422);

  // The last line of defence: code that forgets the check must still be stopped.
  const slipped = await db.query(`UPDATE accounts SET balance = balance - 1 WHERE id = $1`, [payer]).then(() => true, () => false);
  if (slipped) await db.query(`UPDATE accounts SET balance = balance + 1 WHERE id = $1`, [payer]);
  check('the database itself refuses to take the balance below the held amount', !slipped);
}

async function r3() {
  const payer = await funded('payer', 1000);
  const shop = await account('shop');
  const h = (await hold(payer, shop, 1000)).body; // the whole balance

  const first = await capture(h.id, { amount: 400 }, 'shop');
  const f = first.body;
  check('a partial capture answers 201 with the transfer and the hold',
    first.status === 201 && !!f.transactionId && f.fromAccountId === payer && f.toAccountId === shop && f.amount === '400' && f.currency === 'INR' &&
    f.reference === `hold:${h.id}:capture` && f.hold?.status === 'ACTIVE' && f.hold?.captured_amount === '400', first);
  check('the money moved and the rest stays held', (await money(payer)) === '600/600/0' && (await money(shop)) === '400/0/400',
    [await money(payer), await money(shop)]);
  check('capturing more than is left is refused (422)', (await capture(h.id, { amount: 601 }, 'shop')).status === 422);
  check('amount 0 is refused (400)', (await capture(h.id, { amount: 0 }, 'shop')).status === 400);
  check('a capture needs an Idempotency-Key (400)', (await send('shop', 'POST', `/holds/${h.id}/captures`, { amount: 1 })).status === 400);

  const last = await capture(h.id, { amount: 100, final: true }, 'shop');
  check('a final capture closes the hold', last.status === 201 && last.body.hold?.status === 'CAPTURED' && last.body.hold?.captured_amount === '500', last);
  check('the part that was not captured is available again', (await money(payer)) === '500/0/500' && (await money(shop)) === '500/0/500',
    [await money(payer), await money(shop)]);
  check('a closed hold cannot be captured or released (409)',
    (await capture(h.id, { amount: 1 }, 'shop')).status === 409 && (await release(h.id, 'shop')).status === 409);

  const whole = (await hold(payer, shop, 200)).body;
  const all = await capture(whole.id, { amount: 200 }, 'shop');
  check('capturing the full amount closes the hold without "final"', all.body.hold?.status === 'CAPTURED', all);
  const entries = (await send('admin', 'GET', `/accounts/${payer}/entries`)).body.filter((e: any) => e.reference === `hold:${h.id}:capture`);
  check('each capture is one ordinary ledger transaction', entries.map((e: any) => e.amount).sort().join() === '-100,-400', entries);
}

async function r4() {
  const payer = await funded('payer', 1000);
  const shop = await account('shop');
  const other = await account('other');

  const key = randomUUID();
  const one = await hold(payer, shop, 100, {}, 'payer', key);
  const again = await hold(payer, shop, 100, {}, 'payer', key);
  check('a retried hold returns the same hold and reserves once',
    again.status === 201 && again.body.replayed === true && again.body.id === one.body.id && (await money(payer)) === '1000/100/900', again);
  check('the same key with another amount is refused (422)', (await hold(payer, shop, 101, {}, 'payer', key)).status === 422);

  const captureKey = randomUUID();
  const captured = await capture(one.body.id, { amount: 60, final: true }, 'shop', captureKey);
  const retried = await capture(one.body.id, { amount: 60, final: true }, 'shop', captureKey);
  check('a retry of the capture that closed the hold gets the original answer, not a 409',
    retried.status === 201 && retried.body.replayed === true && retried.body.transactionId === captured.body.transactionId, retried);
  const two = (await hold(payer, shop, 100)).body;
  const reused = await capture(two.id, { amount: 60, final: true }, 'shop', captureKey);
  check('the same key and body on another hold is a different request (422)', reused.status === 422 && (await readHold(two.id)).captured_amount === '0', reused);
  await release(two.id);

  // Keys are private per client, for captures as well.
  const three = (await hold(payer, shop, 50)).body;
  const four = (await hold(payer, other, 50)).body;
  const shared = randomUUID();
  const both = [await capture(three.id, { amount: 50 }, 'shop', shared), await capture(four.id, { amount: 50 }, 'other', shared)];
  check('two clients can use the same key for their own captures', both.every((a) => a.status === 201 && !a.body.replayed), both);

  const p2 = await funded('payer', 1000);
  const burstKey = randomUUID();
  const creates = await Promise.all(range(10).map(() => hold(p2, shop, 100, {}, 'payer', burstKey)));
  check('10 copies of one hold request at the same moment create one hold',
    new Set(creates.filter((a) => a.status === 201).map((a) => a.body.id)).size === 1 && (await money(p2)) === '1000/100/900', statuses(creates));
  const target = creates.find((a) => a.status === 201)!.body.id;
  const captureBurst = randomUUID();
  const captures = await Promise.all(range(10).map(() => capture(target, { amount: 30 }, 'shop', captureBurst)));
  check('10 copies of one capture at the same moment capture once',
    new Set(captures.filter((a) => a.status === 201).map((a) => a.body.transactionId)).size === 1 && (await readHold(target)).captured_amount === '30', statuses(captures));

  // The stored responses are deleted after IDEMPOTENCY_RETENTION_HOURS. A retry can still arrive later.
  await db.query(`DELETE FROM idempotency_keys WHERE key LIKE '%' || $1 OR key LIKE '%' || $2`, [burstKey, captureBurst]);
  const lateHold = await hold(p2, shop, 100, {}, 'payer', burstKey);
  const lateCapture = await capture(target, { amount: 30 }, 'shop', captureBurst);
  check('a retried hold after its key expired is refused (409)', lateHold.status === 409, lateHold);
  check('a retried capture after its key expired is refused (409)', lateCapture.status === 409, lateCapture);
  check('the late retries changed nothing', (await money(p2)) === '970/70/900' && (await readHold(target)).captured_amount === '30', await money(p2));
}

async function r5() {
  const payer = await funded('payer', 1000);
  const shop = await account('shop');
  const kept = (await hold(payer, shop, 200)).body;
  const h = (await hold(payer, shop, 300)).body;
  await capture(h.id, { amount: 120 }, 'shop');
  const r = await release(h.id, 'shop');
  check('release answers 200 with the released hold', r.status === 200 && r.body.id === h.id && r.body.status === 'RELEASED' && r.body.captured_amount === '120', r);
  check('only the part that was not captured comes back', (await money(payer)) === '880/200/680', await money(payer));
  const twice = await release(h.id, 'shop');
  check('releasing again answers 200 and changes nothing', twice.status === 200 && twice.body.status === 'RELEASED' && (await money(payer)) === '880/200/680', twice);
  check('a released hold cannot be captured (409)', (await capture(h.id, { amount: 1 }, 'shop')).status === 409);

  const raced = (await hold(payer, shop, 100)).body;
  const burst = await Promise.all(range(10).map(() => release(raced.id, 'shop')));
  check('10 releases at the same moment give the money back once', burst.every((a) => a.status === 200) && (await money(payer)) === '880/200/680',
    [statuses(burst), await money(payer)]);
  await release(kept.id);
}

async function r6() {
  const payer = await funded('payer', 1000);
  const shop = await account('shop');
  check("a client cannot hold money on someone else's account (403)", (await hold(payer, shop, 10, {}, 'shop')).status === 403);
  const h = (await hold(payer, shop, 100, {}, 'payer')).body;
  const seen = await Promise.all((['payer', 'shop', 'admin', 'other', null] as const).map((who) => send(who, 'GET', `/holds/${h.id}`)));
  check('payer, payee and admin can read a hold; a stranger gets 404, no key 401', seen.map((a) => a.status).join() === '200,200,200,404,401', seen.map((a) => a.status));
  check('the payer cannot capture (403)', (await capture(h.id, { amount: 10 }, 'payer')).status === 403);
  check('the payer cannot release (403): a hold is a guarantee for the payee', (await release(h.id, 'payer')).status === 403);
  check('a stranger can neither capture nor release (403)',
    (await capture(h.id, { amount: 10 }, 'other')).status === 403 && (await release(h.id, 'other')).status === 403);
  check('the refused requests changed nothing', (await money(payer)) === '1000/100/900' && (await readHold(h.id)).status === 'ACTIVE', await money(payer));
  check('the payee can capture and release', (await capture(h.id, { amount: 10 }, 'shop')).status === 201 && (await release(h.id, 'shop')).status === 200);
  const missing = randomUUID();
  const unknown = [await send('admin', 'GET', `/holds/${missing}`), await capture(missing, { amount: 1 }), await release(missing)];
  check('an unknown hold answers 404', unknown.every((a) => a.status === 404), unknown);
}

/** The replicas run without the expiry worker here. */
async function r7WithoutWorker() {
  const payer = await funded('payer', 1000);
  const shop = await account('shop');
  const h = (await hold(payer, shop, 100, { expiresInSeconds: 1 })).body;
  await sleep(1400);
  check('an expired hold cannot be captured, even if no worker has closed it yet (409)', (await capture(h.id, { amount: 10 }, 'shop')).status === 409);

  // A capture that arrives in time but has to wait for the row until the hold has expired.
  const waiting = (await hold(payer, shop, 100, { expiresInSeconds: 2 })).body;
  let pending: Promise<Answer> | undefined;
  await db.tx(async (c) => {
    await c.query(`SELECT 1 FROM holds WHERE id = $1 FOR UPDATE`, [waiting.id]);
    pending = capture(waiting.id, { amount: 10 }, 'shop');
    await sleep(Math.max(0, Date.parse(waiting.expires_at) - Date.now()) + 500);
  });
  const late = await pending!;
  check('a capture that waited for the lock until after expires_at is refused (409)', late.status === 409, late);
  check('no money moved', (await money(shop)) === '0/0/0', await money(shop));
}

/** Both replicas run the expiry worker here. */
async function r7WithWorkers() {
  const payer = await funded('payer', 1000);
  const shop = await account('shop');
  const partly = (await hold(payer, shop, 100, { expiresInSeconds: 2 })).body;
  await capture(partly.id, { amount: 40 }, 'shop');
  const many = await Promise.all(range(30).map(() => hold(payer, shop, 10, { expiresInSeconds: 1 })));
  const ids = [partly.id, ...many.map((a) => a.body.id)];
  const count = async () => (await sql(`SELECT count(*)::int AS n FROM holds WHERE id = ANY($1) AND status = 'EXPIRED'`, [ids]))[0].n as number;
  check('the workers close every expired hold', await waitFor('holds to expire', async () => (await count()) === ids.length), await count());
  check('the money is available again, without the captured part', (await money(payer)) === '960/0/960', await money(payer));
  check('an EXPIRED hold can be neither captured nor released (409)',
    (await capture(partly.id, { amount: 1 }, 'shop')).status === 409 && (await release(partly.id, 'shop')).status === 409);
  const events = (await sql(`SELECT count(*)::int AS n, count(DISTINCT aggregate_id)::int AS d FROM outbox WHERE event_type = 'hold.expired' AND aggregate_id = ANY($1)`, [ids]))[0];
  check('two workers expire each hold once: one hold.expired event per hold', events.n === ids.length && events.d === ids.length, events);

  const stuck = (await hold(payer, shop, 5, { expiresInSeconds: 1 })).body.id as string;
  await breaking('holds', `NEW.id = '${stuck}'`, async () => {
    const others = await Promise.all(range(25).map(() => hold(payer, shop, 5, { expiresInSeconds: 1 })));
    const closed = await waitFor('the other holds to expire', async () =>
      (await sql(`SELECT count(*)::int AS n FROM holds WHERE id = ANY($1) AND status = 'EXPIRED'`, [others.map((a) => a.body.id)]))[0].n === others.length, 10_000);
    check('one hold that cannot be closed does not keep the others from expiring', closed && (await money(payer)) === '960/5/955', await money(payer));
  });
  check('and it expires once the problem is gone', await waitFor('the last hold to expire', async () => (await money(payer)) === '960/0/960'), await money(payer));
}

// ---------------------------------------------------------------- R8: everything at once

async function r8Races() {
  const payer = await funded('payer', 100);
  const shop = await account('shop');
  const race = await Promise.all(range(40).flatMap(() => [hold(payer, shop, 5), transfer(payer, shop, 5)]));
  const won = race.filter((a) => a.status === 201).length;
  check('40 holds and 40 transfers of 5 race for 100: exactly 20 win, the rest get 422',
    won === 20 && race.every((a) => a.status === 201 || a.status === 422) && (await money(payer)).endsWith('/0'), [statuses(race), await money(payer)]);

  const p2 = await funded('payer', 1000);
  const s2 = await account('shop');
  const h = (await hold(p2, s2, 100)).body;
  const captures = await Promise.all(range(30).map(() => capture(h.id, { amount: 10 })));
  check('30 captures of 10 race for a hold of 100: exactly 10 win',
    captures.filter((a) => a.status === 201).length === 10 && captures.every((a) => [201, 409, 422].includes(a.status)) && (await money(s2)) === '100/0/100',
    [statuses(captures), await money(s2)]);

  const p3 = await funded('payer', 1000);
  const s3 = await account('shop');
  const holds = await Promise.all(range(30).map(() => hold(p3, s3, 10)));
  const duels = await Promise.all(holds.map((x) => Promise.all([capture(x.body.id, { amount: 10 }), release(x.body.id)])));
  const captured = duels.filter(([c, r]) => c.status === 201 && r.status === 409).length;
  const released = duels.filter(([c, r]) => c.status === 409 && r.status === 200).length;
  check('capture and release race for 30 holds: exactly one side wins each', captured + released === 30, duels.map(([c, r]) => `${c.status}/${r.status}`));
  check('and the money agrees with the winners', (await money(p3)) === `${1000 - 10 * captured}/0/${1000 - 10 * captured}`, [captured, await money(p3)]);
}

async function r8OppositeDirections() {
  const x = await funded('payer', 100_000);
  const y = await funded('shop', 100_000);
  const there = await Promise.all(range(40).map((i) => (i % 2 ? hold(x, y, 10) : hold(y, x, 10))));
  const storm = await Promise.all([
    ...there.flatMap((h) => [capture(h.body.id, { amount: 4 }), capture(h.body.id, { amount: 3 }), hold(x, y, 1, { expiresInSeconds: 1 }), hold(y, x, 1, { expiresInSeconds: 1 })]),
    ...range(120).map((i) => (i % 2 ? transfer(x, y, 1) : transfer(y, x, 1))),
  ]);
  check('captures, holds and transfers in both directions all succeed', storm.every((a) => a.status === 201), statuses(storm));

  // 80 more holds run out while transfers keep both accounts busy in opposite directions.
  const open = async () =>
    (await sql(`SELECT count(*)::int AS n FROM holds WHERE from_account_id = ANY($1) AND status = 'ACTIVE' AND expires_at < now()`, [[x, y]]))[0].n as number;
  let stop = false;
  const answers: Answer[] = [];
  const traffic = range(12).map(async (i) => {
    while (!stop) answers.push(await (i % 2 ? transfer(x, y, 1) : transfer(y, x, 1)));
  });
  let quiet = false;
  try {
    await sleep(1500);
    quiet = await waitFor('the workers to keep up under load', async () => (await open()) === 0);
  } finally {
    stop = true;
    await Promise.all(traffic);
  }
  check('holds expire while both accounts are under load', quiet, await open());
  check('and no transfer is disturbed by it', answers.length > 0 && answers.every((a) => a.status === 201), statuses(answers));
}

/** A step that fails half-way must leave nothing behind, and the same request must work afterwards. */
async function r8HalfWay() {
  type Step = 'create' | 'capture' | 'release';
  const everyStep: Step[] = ['create', 'capture', 'release'];
  const cases: Array<{ name: string; table: string; condition: (payer: string, shop: string) => string; steps: Step[] }> = [
    { name: "the payer's account", table: 'accounts', condition: (payer) => `NEW.id = '${payer}'`, steps: everyStep },
    { name: "the payee's account", table: 'accounts', condition: (_, shop) => `NEW.id = '${shop}'`, steps: ['capture'] },
    { name: 'the hold', table: 'holds', condition: (payer) => `NEW.from_account_id = '${payer}'`, steps: everyStep },
    { name: 'the ledger entries', table: 'entries', condition: (payer) => `NEW.account_id = '${payer}'`, steps: ['capture'] },
    { name: 'the outbox', table: 'outbox', condition: () => `NEW.event_type LIKE 'hold.%'`, steps: everyStep },
  ];
  for (const { name, table, condition, steps } of cases) {
    const payer = await funded('payer', 1000);
    const shop = await account('shop');
    const h = (await hold(payer, shop, 300)).body;
    const spare = (await hold(payer, shop, 50)).body;
    const keys = { create: randomUUID(), capture: randomUUID() };
    const run = {
      create: () => hold(payer, shop, 100, {}, 'admin', keys.create),
      capture: () => capture(h.id, { amount: 120 }, 'admin', keys.capture),
      release: () => release(spare.id),
    };
    const state = async () => JSON.stringify([
      await money(payer), await money(shop), await readHold(h.id), await readHold(spare.id),
      await sql(`SELECT (SELECT count(*) FROM holds WHERE from_account_id = $1) AS holds, (SELECT count(*) FROM entries WHERE account_id = $1) AS entries`, [payer]),
    ]);
    const before = await state();
    const answers: Record<string, number> = {};
    expectFailures = true;
    try {
      await breaking(table, condition(payer, shop), async () => {
        for (const step of steps) answers[step] = (await run[step]()).status;
      });
    } finally {
      expectFailures = false;
    }
    const after = await state();
    check(`if writing ${name} fails, nothing of the step remains`, Object.values(answers).every((x) => x >= 500) && after === before, { answers, before, after });
    const retried = [await run.create(), await run.capture(), await run.release()].map((a) => a.status).join();
    check('and the same requests work afterwards', retried === '201,201,200' && (await money(payer)) === '880/280/600' && (await money(shop)) === '120/0/120',
      [retried, await money(payer), await money(shop)]);
  }
}

async function r8Crash(env: Record<string, string>) {
  const FUNDING = 1_000_000;
  const payer = await funded('payer', FUNDING);
  const shop = await account('shop');
  let retries = 0;
  let stop = false;
  let over = false;
  let captures = 0;
  let total = 0;

  /** A client that never gives up: the same request goes to the other replica until one answers. */
  const insist = async (path: string, body?: unknown) => {
    const key = randomUUID();
    for (let i = turn++; !over; i++) {
      try {
        const replica = i % 2 ? B : A;
        const res = await fetch(replica.base + path, {
          method: 'POST',
          headers: { 'content-type': 'application/json', authorization: `Bearer ${KEYS.admin}`, 'idempotency-key': key },
          body: body === undefined ? undefined : JSON.stringify(body),
          signal: AbortSignal.timeout(5000),
        });
        if (res.ok) return (await res.json()) as any;
        if (res.status < 500) throw Object.assign(new Error(`${path} answered ${res.status}: ${await res.text()}`), { fatal: true });
        serverErrors.push(`POST ${path} -> ${res.status} (crash phase)`);
      } catch (err) {
        if ((err as any).fatal) throw err;
        retries++;
      }
      await sleep(50);
    }
    throw new Error(`${path} got no answer`);
  };
  const client = async (n: number) => {
    for (let i = n; !stop; i++) {
      const h = await insist('/holds', { fromAccountId: payer, toAccountId: shop, amount: 10, currency: 'INR', expiresInSeconds: 3600 });
      holdIds.add(h.id);
      await insist(`/holds/${h.id}/captures`, { amount: 3 });
      captures++;
      total += 3;
      if (i % 3 === 0) await insist(`/holds/${h.id}/release`);
      else {
        const rest = i % 3 === 1 ? { amount: 7 } : { amount: 2, final: true };
        await insist(`/holds/${h.id}/captures`, rest);
        captures++;
        total += rest.amount;
      }
    }
  };
  const clients = Promise.allSettled(range(8).map(client));
  try {
    for (const replica of [A, B]) {
      await sleep(1200);
      await replica.stop('SIGKILL');
      await sleep(300);
      await replica.start(env);
    }
    await sleep(800);
  } finally {
    stop = true;
    setTimeout(() => (over = true), 20_000).unref();
  }
  const failed = (await clients).find((r) => r.status === 'rejected') as PromiseRejectedResult | undefined;
  if (failed) throw failed.reason;
  console.log(`      ${captures} captures, 2 x kill -9, ${retries} requests had to be retried`);
  check('the crashes interrupted requests', captures > 50 && retries > 0, { captures, retries });
  const rows = (await sql(
    `SELECT count(*)::int AS n FROM entries e JOIN transactions t ON t.id = e.transaction_id WHERE e.account_id = $1 AND t.reference LIKE 'hold:%:capture'`, [shop]))[0].n;
  check('every acknowledged capture happened exactly once', rows === captures, { rows, captures });
  check('no money is left held and the payer paid exactly what was captured', (await money(payer)) === `${FUNDING - total}/0/${FUNDING - total}`, [await money(payer), total]);
}

// ---------------------------------------------------------------- R9: events and the read side

const apiSummary = async (id: string) => {
  const { body } = await send('admin', 'GET', `/read/accounts/${id}/summary`);
  return `${body.balance}/${body.held}/${body.available}`;
};

async function readModelDiffers(): Promise<string[]> {
  const wrong: string[] = [];
  for (const { id } of await sql(`SELECT DISTINCT account_id AS id FROM entries WHERE account_id = ANY($1)`, [[...accounts]])) {
    const [ledger, read] = [await money(id), await apiSummary(id)];
    if (ledger !== read) wrong.push(`${id}: ledger ${ledger}, read model ${read}`);
  }
  return wrong;
}

/** Newest event first, and every hold event in a batch of its own: the worst order Kafka could deliver. */
async function rebuildBackwards() {
  const projection = new ProjectionService(db);
  await db.tx(async (c) => {
    await c.query(`LOCK TABLE processed_events, rm_account_balances, rm_account_daily IN ACCESS EXCLUSIVE MODE`);
    await c.query(`TRUNCATE rm_account_balances, rm_account_daily`);
    await c.query(`DELETE FROM processed_events WHERE consumer = $1`, [PROJECTION_CONSUMER]);
    const { rows } = await c.query(`SELECT id, event_type, payload FROM outbox WHERE topic = 'ledger.events' ORDER BY id DESC`);
    let batch: any[] = [];
    const flush = async () => {
      if (batch.length) await projection.applyBatchInTx(c, batch);
      batch = [];
    };
    for (const r of rows) {
      const isHold = String(r.event_type).startsWith('hold.');
      if (isHold || batch.length === 500) await flush();
      batch.push({ eventId: String(r.id), type: r.event_type, data: r.payload });
      if (isHold) await flush();
    }
    await flush();
  });
}

async function r9() {
  const status = async () => (await send('admin', 'GET', '/read/status')).body;

  const ids = [...holdIds];
  const events = await sql(
    `SELECT h.id, h.status, h.captured_amount::text AS captured,
            count(*) FILTER (WHERE o.event_type = 'hold.created')::int  AS created,
            count(*) FILTER (WHERE o.event_type = 'hold.captured')::int AS captures,
            count(*) FILTER (WHERE o.event_type = 'hold.released')::int AS released,
            count(*) FILTER (WHERE o.event_type = 'hold.expired')::int  AS expired,
            (SELECT count(*)::int FROM transactions t WHERE t.reference = 'hold:' || h.id || ':capture') AS transactions
       FROM holds h LEFT JOIN outbox o ON o.aggregate_id = h.id::text AND o.topic = 'ledger.events'
      WHERE h.id = ANY($1) GROUP BY h.id`, [ids]);
  const odd = events.filter((e) => e.created !== 1 || e.captures !== e.transactions ||
    e.released !== (e.status === 'RELEASED' ? 1 : 0) || e.expired !== (e.status === 'EXPIRED' ? 1 : 0));
  check(`every change of the ${ids.length} holds left exactly one event`, events.length === ids.length && odd.length === 0, odd.slice(0, 3));

  if (KAFKA) {
    const caughtUp = () => waitFor('the read side to catch up', async () => {
      const s = await status();
      return s.unpublishedEvents === 0 && s.pendingEvents === 0;
    }, 90_000);
    check('all events went through Kafka', await caughtUp(), await status());

    // An unreadable hold event on every partition, followed by good ones.
    const producer = new KafkaService().client.producer({ createPartitioner: Partitioners.DefaultPartitioner });
    await producer.connect();
    await producer.send({
      topic: EVENTS_TOPIC,
      messages: [0, 1, 2].map((partition) => ({ partition, value: JSON.stringify({ eventId: `900000000000000000${partition}`, type: 'hold.created', data: {} }) })),
    });
    await producer.disconnect();
    const p = await funded('payer', 100);
    const s = await account('shop');
    await Promise.all(range(12).map(() => hold(p, s, 5)));
    check('an unreadable hold event is skipped and does not block the ones behind it', await caughtUp(), await status());
    check('the live read model shows the same balance, held and available amounts', (await readModelDiffers()).length === 0, await readModelDiffers());
  }

  // A hold that stays open, so that the read side has something to show and to lose.
  const payer = await funded('payer', 1000);
  const shop = await account('shop');
  const open = (await hold(payer, shop, 323)).body;
  await capture(open.id, { amount: 200 });
  const projection = new ProjectionService(db);

  await projection.rebuild();
  check('GET /read/accounts/:id/summary shows balance, held and available', (await apiSummary(payer)) === '800/123/677', await apiSummary(payer));
  check('after a rebuild every account of this test agrees with the ledger', (await readModelDiffers()).length === 0, await readModelDiffers());
  const [n] = await sql(`SELECT count(*)::int AS n FROM entries WHERE account_id = $1`, [payer]);
  const summary = (await send('admin', 'GET', `/read/accounts/${payer}/summary`)).body;
  check('holds do not count as entries in the read model', summary.entry_count === n.n, summary);

  await rebuildBackwards();
  check('the events give the same result in the opposite order', (await readModelDiffers()).length === 0, await readModelDiffers());

  // An event that was recorded as processed without being applied. This is also what an old replica
  // does during a rolling deploy: it takes the hold event from Kafka and ignores the unknown type.
  await projection.rebuild();
  const before = (await status()).mismatchedAccounts;
  await db.tx(async (c) => {
    await c.query(`LOCK TABLE processed_events IN ACCESS EXCLUSIVE MODE`);
    const lost = (await hold(payer, shop, 50)).body;
    await c.query(
      `INSERT INTO processed_events (consumer, event_id) SELECT $1, id FROM outbox WHERE aggregate_id = $2 ON CONFLICT DO NOTHING`, [PROJECTION_CONSUMER, lost.id]);
  });
  const during = (await status()).mismatchedAccounts;
  check('GET /read/status counts an account whose held amount is wrong', before === 0 && during === 1, { before, during });
  await projection.rebuild();
  check('a rebuild repairs it', (await status()).mismatchedAccounts === 0 && (await apiSummary(payer)) === '800/173/627', await apiSummary(payer));

  // The cleanup job deletes old published events. The read model must survive that.
  await db.query(`UPDATE outbox SET published_at = now() - interval '30 days' WHERE aggregate_type = 'hold' OR aggregate_id = ANY($1)`, [[...holdIds]]);
  await new MaintenanceService(db).run();
  await projection.rebuild();
  check('the read model can still be rebuilt after the retention cleanup',
    (await status()).mismatchedAccounts === 0 && (await apiSummary(payer)) === '800/173/627', [await status(), await apiSummary(payer)]);
}

// ---------------------------------------------------------------- R10: metrics and the books

async function r10Metrics() {
  done.released = (await sql(`SELECT count(*)::int AS n FROM holds WHERE id = ANY($1) AND status = 'RELEASED'`, [[...holdIds]]))[0].n;
  const texts = await Promise.all([A, B].map(async (r) => (await fetch(`${r.base}/metrics`)).text()));
  const total = (action: string) =>
    texts.reduce((sum, t) => sum + Number(new RegExp(`^holds_total\\{action="${action}"\\} (\\d+)`, 'm').exec(t)?.[1] ?? 0), 0);
  const measured = { created: total('created'), captured: total('captured'), released: total('released') };
  check('holds_total counts every committed change once and no replay or refusal', JSON.stringify(measured) === JSON.stringify(done), { measured, done });
  // Compared more than once: an API that already runs on this database may close a hold in between.
  let seen = {};
  const agrees = await waitFor('holds_active to agree with the database', async () => {
    const gauge = Number(/^holds_active (\d+)/m.exec(await (await fetch(`${A.base}/metrics`)).text())?.[1] ?? NaN);
    const active = (await sql(`SELECT count(*)::int AS n FROM holds WHERE status = 'ACTIVE'`))[0].n;
    seen = { gauge, active };
    return gauge === active;
  }, 3000);
  check('holds_active is the number of open holds', agrees, seen);
}

async function r10Books(deadlocksBefore: number) {
  const ids = [...accounts];
  const open = new Map<string, bigint>();
  for (const id of holdIds) {
    const h = await readHold(id);
    if (h.status === 'ACTIVE') open.set(h.from_account_id, (open.get(h.from_account_id) ?? 0n) + BigInt(h.amount) - BigInt(h.captured_amount));
  }
  const wrong: string[] = [];
  for (const id of ids) {
    const a = (await send('admin', 'GET', `/accounts/${id}`)).body;
    const held = BigInt(a.held ?? -1);
    if (held !== (open.get(id) ?? 0n) || BigInt(a.available ?? -1) !== BigInt(a.balance) - held || BigInt(a.available ?? -1) < 0n) wrong.push(`${id} ${a.balance}/${a.held}/${a.available}`);
  }
  check('held is the open part of the active holds on every account, and available is never negative', wrong.length === 0, wrong.slice(0, 3));
  const [books] = await sql(
    `SELECT (SELECT COALESCE(sum(amount), 0)::text FROM entries) AS total,
            (SELECT count(*)::int FROM accounts a WHERE a.balance <> COALESCE((SELECT sum(amount) FROM entries e WHERE e.account_id = a.id), 0)) AS wrong`);
  check('the books balance and every balance is the sum of its entries', books.total === '0' && books.wrong === 0, books);
  check('no request was answered with a server error', serverErrors.length === 0, serverErrors.slice(0, 5));
  await sleep(1500); // PostgreSQL publishes its counters with a short delay
  const deadlocks = Number((await sql(`SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()`))[0].deadlocks) - deadlocksBefore;
  check('PostgreSQL had to break no deadlock', deadlocks === 0, deadlocks);
}

async function main() {
  const [{ deadlocks }] = await sql(`SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()`);

  // First without the expiry worker, and with a different default lifetime on each replica.
  await Promise.all([A.start({ HOLD_EXPIRY_POLL_MS: '0' }), B.start({ HOLD_EXPIRY_POLL_MS: '0', HOLD_DEFAULT_TTL_SECONDS: '3600' })]);
  await requirement('R1', 'Create a hold', r1);
  await requirement('R2', 'Held money cannot be spent', r2);
  await requirement('R3', 'Capture', r3);
  await requirement('R4', 'Retries', r4);
  await requirement('R5', 'Release', r5);
  await requirement('R6', 'Permissions', r6);
  await requirement('R7', 'Expiry', r7WithoutWorker);
  await requirement('R10', 'Metrics and books', r10Metrics);

  // Then with the worker in both replicas.
  await Promise.all([A.stop('SIGTERM'), B.stop('SIGTERM')]);
  const env = { HOLD_EXPIRY_POLL_MS: '100' };
  await Promise.all([A.start(env), B.start(env)]);
  await requirement('R7', 'Expiry', r7WithWorkers);
  await requirement('R8', 'Concurrency and crashes', r8Races);
  await requirement('R8', 'Concurrency and crashes', r8OppositeDirections);
  await requirement('R8', 'Concurrency and crashes', r8HalfWay);
  await requirement('R8', 'Concurrency and crashes', () => r8Crash(env));
  await requirement('R9', 'Events and read side', r9);
  await requirement('R10', 'Metrics and books', () => r10Books(Number(deadlocks)));
}

main()
  .catch((err) => {
    console.error(err);
    results.set('setup', { title: 'The test could start', passed: 0, failed: 1 });
  })
  .finally(async () => {
    await Promise.all([A.stop('SIGTERM'), B.stop('SIGTERM')]);
    await db.close();
    console.log();
    let failed = 0;
    for (const [id, r] of [...results].sort(([a], [b]) => a.localeCompare(b, undefined, { numeric: true }))) {
      failed += r.failed;
      console.log(`${r.failed ? 'FAIL' : 'PASS'}  ${id.padEnd(4)} ${r.title.padEnd(28)} ${r.passed} of ${r.passed + r.failed}`);
    }
    console.log(failed === 0 ? '\nALL PASSED' : `\n${failed} FAILED`);
    process.exit(failed === 0 ? 0 : 1);
  });

/**
 * Load test against a running server:  npm run load-test
 *
 * Measures throughput and latency of the write path, then proves the load did not break
 * anything: no failed requests, balanced books, and (with Kafka) a read side that catches up.
 *
 *   LOAD_DURATION_S   seconds per scenario (default 15)
 *   LOAD_CONNECTIONS  concurrent connections (default 50)
 */
import 'dotenv/config';
import 'reflect-metadata';
import autocannon from 'autocannon';
import { randomUUID } from 'crypto';
import { appendFileSync } from 'fs';
import { cpus } from 'os';
import { DbService } from '../src/db/db.service';
import { BASE, authHeaders, get } from './lib/api';

const WORLD = '00000000-0000-4000-8000-000000000001';
const DURATION = Number(process.env.LOAD_DURATION_S ?? 15);
const CONNECTIONS = Number(process.env.LOAD_CONNECTIONS ?? 50);
const ACCOUNTS = 200;

async function post(path: string, body: unknown, key?: string) {
  const res = await fetch(BASE + path, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...authHeaders, ...(key ? { 'idempotency-key': key } : {}) },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(`${path} -> ${res.status} ${await res.text()}`);
  return (await res.json()) as any;
}

const pick = <T>(xs: T[]) => xs[Math.floor(Math.random() * xs.length)];

let failures = 0;
function check(name: string, ok: boolean, detail?: unknown) {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${ok ? '' : '  ' + JSON.stringify(detail)}`);
  if (!ok) failures++;
}

async function run(title: string, request: () => { method: 'GET' | 'POST'; path: string; body?: unknown }) {
  const result = await autocannon({
    url: BASE,
    connections: CONNECTIONS,
    duration: DURATION,
    requests: [
      {
        setupRequest: (req) => {
          const r = request();
          return {
            ...req,
            method: r.method,
            path: r.path,
            headers: { 'content-type': 'application/json', 'idempotency-key': randomUUID(), ...authHeaders },
            body: r.body ? JSON.stringify(r.body) : undefined,
          };
        },
      },
    ],
  });
  const failed = result.non2xx + result.errors + result.timeouts;
  console.log(`      ${title}: ${Math.round(result.requests.average)} req/s, p50 ${result.latency.p50} ms, p99 ${result.latency.p99} ms, ${failed} failed`);
  return { title, rps: Math.round(result.requests.average), p50: result.latency.p50, p975: result.latency.p97_5, p99: result.latency.p99, total: result.requests.total, failed };
}

async function main() {
  const db = new DbService();
  console.log(`      preparing ${ACCOUNTS} funded accounts`);
  const accounts: string[] = [];
  for (let i = 0; i < ACCOUNTS; i += 20) {
    const batch = await Promise.all(Array.from({ length: 20 }, (_, j) => post('/accounts', { name: `load-${i + j}`, currency: 'INR' })));
    await Promise.all(batch.map((a) => post('/transfers', { fromAccountId: WORLD, toAccountId: a.id, amount: 1_000_000_000, currency: 'INR' }, randomUUID())));
    accounts.push(...batch.map((a) => a.id));
  }
  const hot = accounts[0];
  const others = accounts.slice(1);

  const status = () => get('/read/status');
  const kafka = (await status()).kafkaEnabled as boolean;
  if (!kafka && process.env.REQUIRE_KAFKA === 'true') check('Kafka is enabled on the server', false);

  const results = [
    await run('Balance reads', () => ({ method: 'GET', path: `/accounts/${pick(accounts)}` })),
    await run('Transfers between random accounts', () => {
      const from = pick(accounts);
      let to = pick(accounts);
      while (to === from) to = pick(accounts);
      return { method: 'POST', path: '/transfers', body: { fromAccountId: from, toAccountId: to, amount: 1, currency: 'INR' } };
    }),
    await run('Transfers out of one hot account', () => (
      { method: 'POST', path: '/transfers', body: { fromAccountId: hot, toAccountId: pick(others), amount: 1, currency: 'INR' } }
    )),
  ];

  // How far behind is the read side at the moment the write load stops, and how fast does it catch up?
  const stoppedAt = Date.now();
  const atStop = kafka ? await status() : undefined;

  // Correctness after the load
  check('no request failed', results.every((r) => r.failed === 0), results.map((r) => r.failed));
  const one = async (sql: string) => (await db.query(sql)).rows[0];
  check('books balance: all entries sum to zero', (await one(`SELECT COALESCE(sum(amount), 0)::text AS s FROM entries`)).s === '0');
  check('every stored balance equals the sum of its entries', (await one(
    `SELECT count(*)::int AS n FROM accounts a
      WHERE a.balance <> COALESCE((SELECT sum(amount) FROM entries e WHERE e.account_id = a.id), 0)`)).n === 0);

  let drain = 'Kafka was disabled, so the read side was not measured.';
  if (kafka) {
    let s = atStop;
    while ((s.unpublishedEvents > 0 || s.pendingEvents > 0) && Date.now() - stoppedAt < 300_000) {
      await new Promise((r) => setTimeout(r, 200));
      s = await status();
    }
    const events = results.slice(1).reduce((n, r) => n + r.total * 2, 0); // each transfer emits 2 events
    drain = `Read side: ${events} events went through outbox, Kafka and the consumer; ${atStop.pendingEvents} were still in flight ` +
      `when the write load stopped and all were applied ${((Date.now() - stoppedAt) / 1000).toFixed(1)} s later.`;
    check('read side caught up after the load', s.unpublishedEvents === 0 && s.pendingEvents === 0, s);
    check('read model equals the ledger for every account', s.mismatchedAccounts === 0, s);
  }

  const table = [
    `| Scenario | Requests/s | p50 | p97.5 | p99 | Requests | Failed |`,
    `|---|---:|---:|---:|---:|---:|---:|`,
    ...results.map((r) => `| ${r.title} | ${r.rps} | ${r.p50} ms | ${r.p975} ms | ${r.p99} ms | ${r.total} | ${r.failed} |`),
    ``,
    `${CONNECTIONS} connections, ${DURATION} s per scenario, one API process, ${cpus().length} CPU cores shared with PostgreSQL, Kafka and the load generator.`,
    drain,
  ].join('\n');
  console.log('\n' + table);
  const title = `Load test${process.env.LOAD_LABEL ? `: ${process.env.LOAD_LABEL}` : ''}`;
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `### ${title}\n\n${table}\n\n`);

  await db.close();
  console.log(failures === 0 ? '\nALL PASSED' : `\n${failures} FAILED`);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

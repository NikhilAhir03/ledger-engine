/**
 * Tests the exchange-rate feed:  npm run build && npm run fx-feed-test
 *
 * Starts a stub rate server (same response shape as the public feed) and its own API instance
 * (port 3197) that reads from it, so the test is deterministic and needs no internet.
 *
 * It resets the INR, USD and EUR rates in the database it runs against (a development database).
 */
import 'dotenv/config';
import 'reflect-metadata';
import { ChildProcess, spawn } from 'child_process';
import { randomUUID } from 'crypto';
import { createServer } from 'http';
import { AddressInfo } from 'net';
import { join } from 'path';
import { DbService } from '../src/db/db.service';

const PORT = 3197;
const BASE = `http://127.0.0.1:${PORT}`;
const CURRENCIES = ['INR', 'USD', 'EUR'];

// What the stub answers: units of quote per 1 base.
const MARKET: Record<string, Record<string, number>> = {
  INR: { USD: 0.012, EUR: 0.011 },
  USD: { INR: 84, EUR: 0.9 },
  EUR: { INR: 92, USD: 1.1 },
};
let mode: 'ok' | 'down' | 'garbage' = 'ok';

let failures = 0;
function check(name: string, ok: boolean, detail?: unknown) {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${ok ? '' : '  ' + JSON.stringify(detail)}`);
  if (!ok) failures++;
}

async function api(method: string, path: string, body?: unknown, idempotencyKey?: string) {
  const res = await fetch(BASE + path, {
    method,
    headers: { 'content-type': 'application/json', ...(idempotencyKey ? { 'idempotency-key': idempotencyKey } : {}) },
    body: body ? JSON.stringify(body) : undefined,
  });
  return { status: res.status, body: (await res.json().catch(() => ({}))) as any };
}

async function main() {
  const db = new DbService();
  let server: ChildProcess | undefined;

  const stub = createServer((req, res) => {
    const url = new URL(req.url ?? '/', 'http://stub');
    const base = url.searchParams.get('base') ?? '';
    const symbols = (url.searchParams.get('symbols') ?? '').split(',');
    if (mode === 'down') {
      res.writeHead(503).end('unavailable');
      return;
    }
    const rates = mode === 'garbage'
      ? Object.fromEntries(symbols.map((s) => [s, s === 'USD' ? -5 : 'not a number']))
      : Object.fromEntries(symbols.filter((s) => MARKET[base]?.[s]).map((s) => [s, MARKET[base][s]]));
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ amount: 1.0, base, date: '2026-12-11', rates }));
  });
  await new Promise<void>((r) => stub.listen(0, '127.0.0.1', r));
  const stubUrl = `http://127.0.0.1:${(stub.address() as AddressInfo).port}/v1/latest?base={base}&symbols={quotes}`;

  try {
    // Start from a clean slate for these three currencies (other tests pin INR/USD by hand).
    await db.query(`DELETE FROM fx_rates WHERE base = ANY($1) AND quote = ANY($1)`, [CURRENCIES]);

    server = spawn(process.execPath, ['dist/main.js'], {
      cwd: join(__dirname, '..'),
      env: {
        ...process.env, PORT: String(PORT), API_KEYS: '', KAFKA_ENABLED: 'false', OTEL_EXPORTER_OTLP_ENDPOINT: '',
        FX_FEED_URL: stubUrl, FX_FEED_CURRENCIES: CURRENCIES.join(','), FX_FEED_SPREAD_BPS: '100', FX_RATE_MAX_AGE_HOURS: '96',
      },
      stdio: 'ignore',
    });
    for (let i = 0; ; i++) {
      if (await fetch(`${BASE}/health/ready`).then((r) => r.ok, () => false)) break;
      if (i > 150 || server.exitCode !== null) throw new Error('API did not start');
      await new Promise((r) => setTimeout(r, 100));
    }
    const rate = async (base: string, quote: string) =>
      ((await api('GET', '/fx-rates')).body as any[]).find((r) => r.base === base && r.quote === quote);

    // The feed is fetched at startup, in the background.
    for (let i = 0; i < 100 && !(await rate('EUR', 'USD')); i++) await new Promise((r) => setTimeout(r, 100));
    const inrUsd = await rate('INR', 'USD');
    check('rates are loaded from the feed at startup, all 6 pairs',
      ((await api('GET', '/fx-rates')).body as any[]).filter((r) => r.source === 'feed' && CURRENCIES.includes(r.base) && CURRENCIES.includes(r.quote)).length === 6);
    check('the spread is taken off: 0.012 less 1 % = 0.01188', inrUsd?.source === 'feed' && Number(inrUsd.rate) === 0.01188, inrUsd);

    // A conversion uses the feed rate.
    const world = (await api('GET', '/system-accounts/world/INR')).body.id;
    const inr = (await api('POST', '/accounts', { name: 'feed-inr', currency: 'INR' })).body;
    const usd = (await api('POST', '/accounts', { name: 'feed-usd', currency: 'USD' })).body;
    await api('POST', '/transfers', { fromAccountId: world, toAccountId: inr.id, amount: 1_000_000, currency: 'INR' }, randomUUID());
    const convert = () => api('POST', '/fx-transfers', { fromAccountId: inr.id, toAccountId: usd.id, amount: 100_000 }, randomUUID());
    const first = await convert();
    check('Rs 1,000.00 at the feed rate becomes $11.88', first.status === 201 && first.body.targetAmount === '1188', first);

    // The market moves; the next refresh picks it up.
    MARKET.INR.USD = 0.0125;
    const refreshed = await api('POST', '/fx-rates/refresh');
    check('a refresh updates the rates', refreshed.status === 200 && refreshed.body.updated === 6 && refreshed.body.failed.length === 0, refreshed);
    check('new rate after the refresh: 0.0125 less 1 % = 0.012375', Number((await rate('INR', 'USD')).rate) === 0.012375);

    // A rate set by hand is pinned.
    await api('PUT', '/fx-rates/INR/USD', { rate: '0.02' });
    const withPin = await api('POST', '/fx-rates/refresh');
    const pinned = await rate('INR', 'USD');
    check('a manual rate is not overwritten by the feed', withPin.body.keptManual === 1 && pinned.source === 'manual' && Number(pinned.rate) === 0.02, { withPin: withPin.body, pinned });
    await api('DELETE', '/fx-rates/INR/USD');
    await api('POST', '/fx-rates/refresh');
    check('removing the manual rate hands the pair back to the feed', (await rate('INR', 'USD'))?.source === 'feed');

    // Feed outage: nothing breaks, the last rates stay.
    mode = 'down';
    const before = JSON.stringify((await api('GET', '/fx-rates')).body);
    const outage = await api('POST', '/fx-rates/refresh');
    check('feed down: refresh reports the failure for every base', outage.status === 200 && outage.body.updated === 0 && outage.body.failed.length === 3, outage);
    check('feed down: the previous rates are kept and still usable',
      JSON.stringify((await api('GET', '/fx-rates')).body) === before && (await convert()).status === 201);

    // Feed sends nonsense: ignored.
    mode = 'garbage';
    const garbage = await api('POST', '/fx-rates/refresh');
    check('negative or non-numeric rates are never stored',
      garbage.body.updated === 0 && JSON.stringify((await api('GET', '/fx-rates')).body) === before, garbage);

    // The feed has been dead for a long time: refuse to convert at an old price.
    await db.query(`UPDATE fx_rates SET updated_at = now() - interval '10 days' WHERE base = 'INR' AND quote = 'USD'`);
    const stale = await convert();
    check('a feed rate older than the limit is refused (422), no money moves', stale.status === 422 && /hours old/.test(stale.body.message ?? ''), stale);
    mode = 'ok';
    await api('POST', '/fx-rates/refresh');
    check('conversions work again as soon as the feed delivers a fresh rate', (await convert()).status === 201);

    check('the API stayed healthy throughout', (await fetch(`${BASE}/health/ready`)).ok);
  } finally {
    server?.kill('SIGKILL');
    stub.close();
    // Leave no feed rows behind that could go stale for other tests.
    await db.query(`DELETE FROM fx_rates WHERE source = 'feed'`);
    await db.close();
  }
}

main()
  .catch((err) => {
    console.error(err);
    failures++;
  })
  .finally(() => {
    console.log(failures === 0 ? '\nALL PASSED' : `\n${failures} FAILED`);
    process.exit(failures === 0 ? 0 : 1);
  });

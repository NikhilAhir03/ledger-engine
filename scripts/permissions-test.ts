/**
 * Tests per-client permissions:  npm run build && npm run permissions-test
 *
 * Starts its own API instance (port 3199) with one admin key and two client keys, so it does
 * not depend on how the main instance is configured.
 */
import 'dotenv/config';
import { ChildProcess, spawn } from 'child_process';
import { randomUUID } from 'crypto';
import { join } from 'path';

const PORT = 3199;
const BASE = `http://localhost:${PORT}`;
const WORLD = '00000000-0000-4000-8000-000000000001';
const KEYS = { admin: 'root-secret', alice: 'alice-secret', bob: 'bob-secret' };

let failures = 0;
function check(name: string, ok: boolean, detail?: unknown) {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${ok ? '' : '  ' + JSON.stringify(detail)}`);
  if (!ok) failures++;
}

async function as(who: keyof typeof KEYS | null, method: string, path: string, body?: unknown, idempotencyKey?: string) {
  const res = await fetch(BASE + path, {
    method,
    headers: {
      'content-type': 'application/json',
      ...(who ? { authorization: `Bearer ${KEYS[who]}` } : {}),
      ...(idempotencyKey ? { 'idempotency-key': idempotencyKey } : {}),
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  return { status: res.status, body: (await res.json().catch(() => ({}))) as any };
}

async function main(server: ChildProcess) {
  for (let i = 0; ; i++) {
    if (await fetch(`${BASE}/health/ready`).then((r) => r.ok, () => false)) break;
    if (i > 150 || server.exitCode !== null) throw new Error('API did not start');
    await new Promise((r) => setTimeout(r, 100));
  }

  check('no key -> 401', (await as(null, 'GET', `/accounts/${WORLD}`)).status === 401);

  const a = (await as('alice', 'POST', '/accounts', { name: 'alice-main', currency: 'INR' })).body;
  const b = (await as('bob', 'POST', '/accounts', { name: 'bob-main', currency: 'INR' })).body;
  check('accounts belong to the client that created them', a.owner === 'alice' && b.owner === 'bob', { a, b });
  check('a client cannot create an account for someone else (403)',
    (await as('alice', 'POST', '/accounts', { name: 'x', currency: 'INR', owner: 'bob' })).status === 403);

  // Deposits come from the world account, which only an admin key may debit.
  const transfer = (from: string, to: string, amount: number) => ({ fromAccountId: from, toAccountId: to, amount, currency: 'INR' });
  check('a client cannot take money out of the world account (403)',
    (await as('alice', 'POST', '/transfers', transfer(WORLD, a.id, 1_000_000), randomUUID())).status === 403);
  check('an admin key can deposit', (await as('admin', 'POST', '/transfers', transfer(WORLD, a.id, 1000), randomUUID())).status === 201);

  check('owner reads her account', (await as('alice', 'GET', `/accounts/${a.id}`)).body.balance === '1000');
  check("another client cannot see it: account, entries and read model all answer 404",
    (await as('bob', 'GET', `/accounts/${a.id}`)).status === 404 &&
    (await as('bob', 'GET', `/accounts/${a.id}/entries`)).status === 404 &&
    (await as('bob', 'GET', `/read/accounts/${a.id}/summary`)).status === 404 &&
    (await as('bob', 'GET', `/read/accounts/${a.id}/daily`)).status === 404);
  check('an admin key can see every account', (await as('admin', 'GET', `/accounts/${a.id}`)).status === 200);

  check('owner can pay into another client\'s account', (await as('alice', 'POST', '/transfers', transfer(a.id, b.id, 100), randomUUID())).status === 201);
  check('a client cannot move money OUT of another client\'s account (403)',
    (await as('bob', 'POST', '/transfers', transfer(a.id, b.id, 100), randomUUID())).status === 403);
  check('a client cannot convert money out of another client\'s account (403)',
    (await as('bob', 'POST', '/fx-transfers', { fromAccountId: a.id, toAccountId: b.id, amount: 100 }, randomUUID())).status === 403);
  check('the refused requests moved nothing', (await as('alice', 'GET', `/accounts/${a.id}`)).body.balance === '900');

  const payout = { accountId: a.id, amount: 50, currency: 'INR', destination: 'upi:alice@okbank' };
  check('a client cannot pay out from another client\'s account (403)', (await as('bob', 'POST', '/payouts', payout, randomUUID())).status === 403);
  const mine = await as('alice', 'POST', '/payouts', payout, randomUUID());
  check('owner can pay out', mine.status === 202, mine);
  check('only the owner can see the payout', (await as('alice', 'GET', `/payouts/${mine.body.id}`)).status === 200 &&
    (await as('bob', 'GET', `/payouts/${mine.body.id}`)).status === 404);

  // Idempotency keys are private per client.
  const shared = randomUUID();
  const first = await as('alice', 'POST', '/transfers', transfer(a.id, b.id, 1), shared);
  const second = await as('bob', 'POST', '/transfers', transfer(b.id, a.id, 2), shared);
  check('two clients can use the same Idempotency-Key independently',
    first.status === 201 && second.status === 201 && second.body.replayed !== true && second.body.transactionId !== first.body.transactionId, { first, second });
  const again = await as('alice', 'POST', '/transfers', transfer(a.id, b.id, 1), shared);
  check('each client still gets its own replay', again.body.replayed === true && again.body.transactionId === first.body.transactionId, again);

  check('admin-only endpoints refuse client keys (403)',
    (await as('alice', 'GET', '/read/status')).status === 403 &&
    (await as('alice', 'PUT', '/fx-rates/INR/USD', { rate: '0.012' })).status === 403 &&
    (await as('alice', 'GET', '/system-accounts/world/USD')).status === 403 &&
    (await as('alice', 'GET', `/fake-bank/payments/${mine.body.id}`)).status === 403);
  check('admin-only endpoints accept the admin key', (await as('admin', 'GET', '/read/status')).status === 200 &&
    (await as('admin', 'GET', '/system-accounts/world/USD')).status === 200);
  check('health and metrics need no key', (await as(null, 'GET', '/health/ready')).status === 200 && (await fetch(`${BASE}/metrics`)).status === 200);
}

const server = spawn(process.execPath, ['dist/main.js'], {
  cwd: join(__dirname, '..'),
  env: {
    ...process.env,
    PORT: String(PORT),
    API_KEYS: `${KEYS.admin},alice:${KEYS.alice},bob:${KEYS.bob}`,
    KAFKA_ENABLED: 'false',
    OTEL_EXPORTER_OTLP_ENDPOINT: '',
  },
  stdio: 'ignore',
});

main(server)
  .catch((err) => {
    console.error(err);
    failures++;
  })
  .finally(() => {
    server.kill('SIGKILL');
    console.log(failures === 0 ? '\nALL PASSED' : `\n${failures} FAILED`);
    process.exit(failures === 0 ? 0 : 1);
  });

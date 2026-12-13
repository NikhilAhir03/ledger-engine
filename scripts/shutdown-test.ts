/**
 * Graceful-shutdown test:  npm run build && npm run shutdown-test
 *
 * Starts its own API instance (port 3198), sends 300 concurrent transfers on one hot account
 * and SIGTERM while they are in flight. A correct shutdown stops taking new requests, finishes
 * the ones it already has, and then exits on its own. It must never answer 5xx because it
 * closed the database pool too early, and it must never hang.
 *
 * Skipped on Windows, where a process cannot be sent SIGTERM (it is always terminated hard;
 * that case is what the crash test covers).
 */
import 'dotenv/config';
import 'reflect-metadata';
import { spawn } from 'child_process';
import { randomUUID } from 'crypto';
import { join } from 'path';
import { DbService } from '../src/db/db.service';

const PORT = 3198;
const BASE = `http://127.0.0.1:${PORT}`;
const WORLD = '00000000-0000-4000-8000-000000000001';
const REQUESTS = 300;

let failures = 0;
function check(name: string, ok: boolean, detail?: unknown) {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${ok ? '' : '  ' + JSON.stringify(detail)}`);
  if (!ok) failures++;
}

async function post(path: string, body: unknown) {
  const res = await fetch(BASE + path, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'idempotency-key': randomUUID() },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(20_000),
  });
  return { status: res.status, body: (await res.json().catch(() => ({}))) as any };
}

async function main() {
  if (process.platform === 'win32') {
    console.log('SKIP  graceful shutdown test (no SIGTERM on Windows)');
    return;
  }
  const db = new DbService();
  const server = spawn(process.execPath, ['dist/main.js'], {
    cwd: join(__dirname, '..'),
    env: { ...process.env, PORT: String(PORT), API_KEYS: '' },
    stdio: 'ignore',
  });
  const exited = new Promise<{ code: number | null; signal: string | null; at: number }>((resolve) =>
    server.once('exit', (code, signal) => resolve({ code, signal, at: Date.now() })));
  try {
    for (let i = 0; ; i++) {
      if (await fetch(`${BASE}/health/ready`).then((r) => r.ok, () => false)) break;
      if (i > 150 || server.exitCode !== null) throw new Error('API did not start');
      await new Promise((r) => setTimeout(r, 100));
    }
    const hot = (await post('/accounts', { name: 'shutdown-hot', currency: 'INR' })).body;
    const other = (await post('/accounts', { name: 'shutdown-other', currency: 'INR' })).body;
    await post('/transfers', { fromAccountId: WORLD, toAccountId: hot.id, amount: 1_000_000, currency: 'INR' });

    const statuses: Record<string, number> = {};
    const requests = Array.from({ length: REQUESTS }, () =>
      post('/transfers', { fromAccountId: hot.id, toAccountId: other.id, amount: 1, currency: 'INR' })
        .then((r) => String(r.status), () => 'connection closed')
        .then((s) => (statuses[s] = (statuses[s] ?? 0) + 1)));

    await new Promise((r) => setTimeout(r, 150));
    const sentAt = Date.now();
    server.kill('SIGTERM');

    const outcome = await Promise.race([exited, new Promise<undefined>((r) => setTimeout(() => r(undefined), 30_000))]);
    check('the API exits on its own after SIGTERM', outcome !== undefined, 'still running after 30 s');
    if (outcome) {
      console.log(`      exited ${outcome.at - sentAt} ms after SIGTERM (${outcome.signal ?? `code ${outcome.code}`})`);
      check('it exits cleanly (by the signal or with code 0)', outcome.signal === 'SIGTERM' || outcome.code === 0, outcome);
    }
    await Promise.all(requests);
    console.log(`      responses: ${JSON.stringify(statuses)}`);

    const answered = statuses['201'] ?? 0;
    const serverErrors = Object.entries(statuses).filter(([s]) => s.startsWith('5')).reduce((n, [, c]) => n + c, 0);
    check('SIGTERM arrived while requests were in flight', answered < REQUESTS || (outcome !== undefined && outcome.at - sentAt > 50), statuses);
    check('no request was answered with a server error during shutdown', serverErrors === 0, statuses);

    const applied = (await db.query(
      `SELECT count(*)::int AS n FROM entries WHERE account_id = $1 AND amount > 0`, [other.id])).rows[0].n as number;
    const balance = (await db.query(`SELECT balance::text AS b FROM accounts WHERE id = $1`, [hot.id])).rows[0].b;
    check('every request that got 201 was applied; nothing was half-applied',
      applied >= answered && applied <= REQUESTS && balance === String(1_000_000 - applied), { answered, applied, balance });
  } finally {
    server.kill('SIGKILL');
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

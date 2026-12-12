/**
 * Verifies distributed tracing end to end:  npm run tracing-check
 * Needs Jaeger (docker compose --profile observability up -d) and the API started with
 * OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
 *
 * Sends one transfer and one payout with a known trace id, then reads the traces back from
 * Jaeger and checks that a single trace covers every hop:
 *   HTTP request -> SQL statements -> outbox -> Kafka -> read-model consumer
 *   HTTP request -> payout worker (another process loop, later in time) -> bank -> settle
 */
import { randomBytes, randomUUID } from 'crypto';
import { call, get } from './lib/api';

const JAEGER = process.env.JAEGER_URL ?? 'http://localhost:16686';
const WORLD = '00000000-0000-4000-8000-000000000001';

let failures = 0;
function check(name: string, ok: boolean, detail?: unknown) {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${ok ? '' : '  ' + JSON.stringify(detail)}`);
  if (!ok) failures++;
}

interface JaegerSpan { spanID: string; operationName: string; references: Array<{ refType: string; spanID: string }> }

async function traced(path: string, body: unknown) {
  const traceId = randomBytes(16).toString('hex');
  const res = await fetch(`${process.env.BASE_URL ?? `http://localhost:${process.env.PORT ?? 3000}`}${path}`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'idempotency-key': randomUUID(),
      traceparent: `00-${traceId}-${randomBytes(8).toString('hex')}-01`, // sampled
      ...(process.env.API_KEY ? { authorization: `Bearer ${process.env.API_KEY}` } : {}),
    },
    body: JSON.stringify(body),
  });
  return { traceId, status: res.status, body: (await res.json()) as any };
}

/** Polls Jaeger until the trace contains every expected operation (spans arrive in batches). */
async function fetchTrace(traceId: string, expected: Record<string, number>): Promise<JaegerSpan[]> {
  const deadline = Date.now() + 60_000;
  let spans: JaegerSpan[] = [];
  for (;;) {
    const res = await fetch(`${JAEGER}/api/traces/${traceId}`).catch(() => undefined);
    if (res?.ok) spans = ((await res.json()) as any).data?.[0]?.spans ?? [];
    const complete = Object.entries(expected).every(([name, n]) => spans.filter((s) => s.operationName.startsWith(name)).length >= n);
    if (complete || Date.now() > deadline) return spans;
    await new Promise((r) => setTimeout(r, 1000));
  }
}

function verify(label: string, spans: JaegerSpan[], expected: Record<string, number>) {
  const count = (name: string) => spans.filter((s) => s.operationName.startsWith(name)).length;
  for (const [name, n] of Object.entries(expected)) {
    check(`${label}: trace contains ${n === 1 ? 'a' : `at least ${n}`} "${name}" span${n === 1 ? '' : 's'}`, count(name) >= n, { found: count(name), total: spans.length });
  }
  const byId = new Map(spans.map((s) => [s.spanID, s]));
  const parentOf = (s: JaegerSpan) => byId.get(s.references.find((r) => r.refType === 'CHILD_OF')?.spanID ?? '');
  const consumed = spans.filter((s) => s.operationName === 'projection apply');
  check(`${label}: every "projection apply" span is a child of an "outbox publish" span (the Kafka hop)`,
    consumed.length > 0 && consumed.every((s) => parentOf(s)?.operationName === 'outbox publish'));
}

async function main() {
  const alice = (await call('POST', '/accounts', { name: 'alice', currency: 'INR' })).body;

  const transfer = await traced('/transfers', { fromAccountId: WORLD, toAccountId: alice.id, amount: 1000, currency: 'INR' });
  check('transfer accepted', transfer.status === 201, transfer);
  const payout = await traced('/payouts', { accountId: alice.id, amount: 100, currency: 'INR', destination: 'upi:alice@okbank' });
  check('payout accepted', payout.status === 202, payout);
  for (let i = 0; i < 100 && (await get(`/payouts/${payout.body.id}`)).status !== 'SETTLED'; i++) await new Promise((r) => setTimeout(r, 200));

  // transfer: 2 events (ledger.posted, transfer.completed)
  const transferSpans = { 'POST /transfers': 1, 'pg.query': 5, 'outbox publish': 2, 'projection apply': 2 };
  verify('transfer', await fetchTrace(transfer.traceId, transferSpans), transferSpans);

  // payout: reserve (2 events) in the request, settle (2 events) later in the worker
  const payoutSpans = { 'POST /payouts': 1, 'payout attempt': 1, 'pg.query': 10, 'outbox publish': 4, 'projection apply': 4 };
  verify('payout', await fetchTrace(payout.traceId, payoutSpans), payoutSpans);

  console.log(`\nOpen a trace: ${JAEGER}/trace/${payout.traceId}`);
  console.log(failures === 0 ? 'ALL PASSED' : `${failures} FAILED`);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

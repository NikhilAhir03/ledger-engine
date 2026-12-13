/**
 * Mock bank: a separate service that plays the payment provider over HTTP.
 *   node dist/mock-bank/main.js        (MOCK_BANK_PORT, default 4000)
 *
 * It verifies the request signature, deduplicates on the Idempotency-Key and keeps what it
 * paid in its own tables. For a "lost-ack" destination it really pays and then drops the
 * connection without answering, which is what a lost response looks like on the network.
 */
import 'dotenv/config';
import { timingSafeEqual } from 'crypto';
import { IncomingMessage, ServerResponse, createServer } from 'http';
import { DbService } from '../db/db.service';
import { BankPayment, signBankRequest } from '../payouts/bank.client';
import { SimulatedBank } from '../payouts/simulated-bank';

// Not BANK_PORT: Kubernetes injects BANK_PORT=tcp://<ip>:4000 into every pod next to a Service called "bank".
const PORT = Number(process.env.MOCK_BANK_PORT ?? 4000);
const SECRET = process.env.BANK_API_SECRET ?? 'dev-bank-secret';
const MAX_CLOCK_SKEW_MS = 5 * 60_000;

const db = new DbService();
const bank = new SimulatedBank(db);

function json(res: ServerResponse, status: number, body: unknown) {
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify(body));
}

function readBody(req: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => resolve(Buffer.concat(chunks).toString()));
    req.on('error', reject);
  });
}

function signatureValid(req: IncomingMessage, body: string) {
  const timestamp = String(req.headers['x-timestamp'] ?? '');
  const signature = String(req.headers['x-signature'] ?? '');
  if (!/^\d+$/.test(timestamp) || Math.abs(Date.now() - Number(timestamp)) > MAX_CLOCK_SKEW_MS) return false;
  const expected = Buffer.from(signBankRequest(SECRET, timestamp, body));
  const given = Buffer.from(signature);
  return expected.length === given.length && timingSafeEqual(expected, given);
}

const server = createServer(async (req, res) => {
  try {
    const url = req.url ?? '';
    if (req.method === 'GET' && url === '/health') return json(res, 200, { status: 'ok' });

    const body = await readBody(req);
    if (!signatureValid(req, body)) return json(res, 401, { error: 'invalid signature' });

    if (req.method === 'POST' && url === '/payments') {
      const p = JSON.parse(body) as BankPayment;
      if (!p.payoutId || req.headers['idempotency-key'] !== p.payoutId) {
        return json(res, 400, { error: 'Idempotency-Key header must equal payoutId' });
      }
      const result = await bank.pay(p);
      switch (result.outcome) {
        case 'paid':
          return json(res, 201, { bankReference: result.bankReference });
        case 'rejected':
          return json(res, 422, { error: result.reason });
        case 'unavailable':
          return json(res, 503, { error: result.reason });
        case 'paid-but-response-lost':
          return void res.destroy(); // paid, but the caller never hears about it
      }
    }

    const match = /^\/payments\/([0-9a-f-]{36})$/.exec(url);
    if (req.method === 'GET' && match) {
      const status = await bank.status(match[1]);
      return status.status === 'PAID'
        ? json(res, 200, { status: 'PAID', bankReference: status.bankReference })
        : json(res, 404, { error: 'payment not found' });
    }
    return json(res, 404, { error: 'not found' });
  } catch (err) {
    return json(res, 500, { error: (err as Error).message });
  }
});

server.listen(PORT, () => console.log(`mock bank listening on :${PORT}`));

for (const signal of ['SIGTERM', 'SIGINT'] as const) {
  process.once(signal, () => {
    server.close(() => void db.close().finally(() => process.exit(0)));
    server.closeIdleConnections();
    setTimeout(() => process.exit(0), 5000).unref();
  });
}

import { Injectable } from '@nestjs/common';
import { createHmac } from 'crypto';
import { DbService } from '../db/db.service';
import { SimulatedBank } from './simulated-bank';

export class PermanentBankError extends Error {}   // e.g. invalid account: retrying will never help
export class TransientBankError extends Error {}   // e.g. timeout / 503: retry with backoff

export interface BankPayment {
  payoutId: string;
  amount: string;
  currency: string;
  destination: string;
}

export interface BankClient {
  /** Must be idempotent on payoutId: sending the same payout twice pays once. */
  send(p: BankPayment): Promise<{ bankReference: string }>;
  /** Used before giving up, in case the bank paid but its response was lost. */
  getStatus(payoutId: string): Promise<{ status: 'PAID'; bankReference: string } | { status: 'NOT_FOUND' }>;
}

export const BANK_CLIENT = Symbol('BANK_CLIENT');

/** The simulated bank inside this process. Default for local development: nothing else to start. */
@Injectable()
export class FakeBankClient implements BankClient {
  private readonly bank: SimulatedBank;

  constructor(db: DbService) {
    this.bank = new SimulatedBank(db);
  }

  async send(p: BankPayment) {
    const result = await this.bank.pay(p);
    switch (result.outcome) {
      case 'paid':
        return { bankReference: result.bankReference };
      case 'rejected':
        throw new PermanentBankError(result.reason);
      case 'unavailable':
        throw new TransientBankError(result.reason);
      case 'paid-but-response-lost':
        throw new TransientBankError('timeout after the bank processed the payment');
    }
  }

  getStatus(payoutId: string) {
    return this.bank.status(payoutId);
  }
}

export function signBankRequest(secret: string, timestamp: string, body: string) {
  return createHmac('sha256', secret).update(`${timestamp}.${body}`).digest('hex');
}

/**
 * A bank behind HTTP, the way a real payment provider is reached (set BANK_URL to use it):
 *
 *   POST {BANK_URL}/payments           create a payment; the payout id is the Idempotency-Key
 *   GET  {BANK_URL}/payments/:payoutId look a payment up
 *
 * Every request is signed with HMAC-SHA256 over "<timestamp>.<body>" (BANK_API_SECRET).
 * How answers are read:
 *   2xx                          paid
 *   4xx                          the bank refused the payment: permanent, do not retry
 *   5xx, 401, 403, 408, 425, 429 retry later (401/403 are about our credentials, not the payment)
 *   no answer (network error, connection closed, timeout)   unknown: retry later, and ask for
 *                                the status before giving up, because the bank may have paid
 */
@Injectable()
export class HttpBankClient implements BankClient {
  private readonly baseUrl = (process.env.BANK_URL ?? '').replace(/\/+$/, '');
  private readonly secret = process.env.BANK_API_SECRET ?? 'dev-bank-secret';
  private readonly timeoutMs = Number(process.env.PAYOUT_BANK_TIMEOUT_MS ?? 10_000);

  private async request(method: 'GET' | 'POST', path: string, body?: unknown, idempotencyKey?: string): Promise<Response> {
    const payload = body === undefined ? '' : JSON.stringify(body);
    const timestamp = String(Date.now());
    try {
      return await fetch(this.baseUrl + path, {
        method,
        headers: {
          'content-type': 'application/json',
          'x-timestamp': timestamp,
          'x-signature': signBankRequest(this.secret, timestamp, payload),
          ...(idempotencyKey ? { 'idempotency-key': idempotencyKey } : {}),
        },
        body: body === undefined ? undefined : payload,
        signal: AbortSignal.timeout(this.timeoutMs),
      });
    } catch (err) {
      const cause = (err as { cause?: { code?: string } }).cause?.code;
      throw new TransientBankError(`no answer from the bank (${cause ?? (err as Error).name}: ${(err as Error).message})`);
    }
  }

  async send(p: BankPayment) {
    const res = await this.request('POST', '/payments', p, p.payoutId);
    const body = (await res.json().catch(() => ({}))) as { bankReference?: string; error?: string };
    if (res.ok && typeof body.bankReference === 'string') return { bankReference: body.bankReference };
    const reason = body.error ?? `bank answered ${res.status}`;
    // 401/403 say something about our credentials, not about this payment: never refund because of them.
    if (res.status >= 500 || [401, 403, 408, 425, 429].includes(res.status) || res.ok) throw new TransientBankError(reason);
    throw new PermanentBankError(reason);
  }

  async getStatus(payoutId: string) {
    const res = await this.request('GET', `/payments/${payoutId}`);
    if (res.status === 404) return { status: 'NOT_FOUND' as const };
    const body = (await res.json().catch(() => ({}))) as { bankReference?: string };
    if (res.ok && typeof body.bankReference === 'string') return { status: 'PAID' as const, bankReference: body.bankReference };
    // Anything else is "we do not know": the worker then parks the payout for a person to look at.
    throw new TransientBankError(`bank status check answered ${res.status}`);
  }
}

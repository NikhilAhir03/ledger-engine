import { Injectable } from '@nestjs/common';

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

/**
 * In-memory fake bank for local runs and tests. Behaviour is chosen by the destination string:
 *   "...reject..."   -> permanent rejection
 *   "...flaky..."    -> fails twice with a timeout, then succeeds
 *   "...down..."     -> always unavailable (retries get exhausted)
 *   "...lost-ack..." -> pays on the first call but the response is "lost" (timeout);
 *                       the retry must NOT pay a second time
 *   anything else    -> succeeds
 * FAKE_BANK_TRANSIENT_RATE (0..1) adds random timeouts on top.
 */
@Injectable()
export class FakeBankClient implements BankClient {
  readonly payments = new Map<string, BankPayment & { bankReference: string; paidAt: Date }>();
  private readonly calls = new Map<string, number>();
  private readonly randomFailRate = Number(process.env.FAKE_BANK_TRANSIENT_RATE ?? 0);

  async send(p: BankPayment) {
    const n = (this.calls.get(p.payoutId) ?? 0) + 1;
    this.calls.set(p.payoutId, n);
    await new Promise((r) => setTimeout(r, 20 + Math.random() * 30)); // network latency

    const existing = this.payments.get(p.payoutId);
    if (existing) return { bankReference: existing.bankReference }; // idempotent

    if (p.destination.includes('reject')) throw new PermanentBankError('beneficiary account invalid');
    if (p.destination.includes('down')) throw new TransientBankError('bank unavailable (503)');
    if (p.destination.includes('flaky') && n <= 2) throw new TransientBankError('bank timeout');
    if (Math.random() < this.randomFailRate) throw new TransientBankError('random bank timeout');

    const bankReference = `BANK-${p.payoutId.slice(0, 8).toUpperCase()}`;
    this.payments.set(p.payoutId, { ...p, bankReference, paidAt: new Date() });
    if (p.destination.includes('lost-ack') && n === 1) {
      throw new TransientBankError('timeout after the bank processed the payment');
    }
    return { bankReference };
  }

  async getStatus(payoutId: string) {
    const p = this.payments.get(payoutId);
    return p ? { status: 'PAID' as const, bankReference: p.bankReference } : { status: 'NOT_FOUND' as const };
  }

  callCount(payoutId: string) {
    return this.calls.get(payoutId) ?? 0;
  }
}

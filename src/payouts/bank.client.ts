import { Injectable } from '@nestjs/common';
import { DbService } from '../db/db.service';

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
 * Simulated bank for local runs and tests. Its state lives in its own tables and is written
 * outside the ledger's transactions, the way a real external system behaves: it keeps what it
 * paid even if this process is killed. Behaviour is chosen by the destination string:
 *   "...reject..."   -> permanent rejection
 *   "...flaky..."    -> the first two calls time out, the third succeeds
 *   "...down..."     -> always unavailable (retries get exhausted)
 *   "...lost-ack..." -> pays on the first call but the response is "lost" (timeout);
 *                       the retry must NOT pay a second time
 *   anything else    -> succeeds
 * FAKE_BANK_TRANSIENT_RATE (0..1) adds random timeouts on top.
 */
@Injectable()
export class FakeBankClient implements BankClient {
  private readonly randomFailRate = Number(process.env.FAKE_BANK_TRANSIENT_RATE ?? 0);

  constructor(private readonly db: DbService) {}

  async send(p: BankPayment) {
    const { rows: [{ calls }] } = await this.db.query(
      `INSERT INTO fake_bank_calls (payout_id, calls) VALUES ($1, 1)
       ON CONFLICT (payout_id) DO UPDATE SET calls = fake_bank_calls.calls + 1
       RETURNING calls`,
      [p.payoutId],
    );
    await new Promise((r) => setTimeout(r, 20 + Math.random() * 30)); // network latency

    const existing = await this.getStatus(p.payoutId);
    if (existing.status === 'PAID') return { bankReference: existing.bankReference }; // idempotent

    if (p.destination.includes('reject')) throw new PermanentBankError('beneficiary account invalid');
    if (p.destination.includes('down')) throw new TransientBankError('bank unavailable (503)');
    if (p.destination.includes('flaky') && calls <= 2) throw new TransientBankError('bank timeout');
    if (Math.random() < this.randomFailRate) throw new TransientBankError('random bank timeout');

    const bankReference = `BANK-${p.payoutId.slice(0, 8).toUpperCase()}`;
    await this.db.query(
      `INSERT INTO fake_bank_payments (payout_id, amount, currency, destination, bank_reference)
       VALUES ($1, $2, $3, $4, $5) ON CONFLICT (payout_id) DO NOTHING`,
      [p.payoutId, p.amount, p.currency, p.destination, bankReference],
    );
    if (p.destination.includes('lost-ack') && calls === 1) {
      throw new TransientBankError('timeout after the bank processed the payment');
    }
    return { bankReference };
  }

  async getStatus(payoutId: string) {
    const { rows } = await this.db.query(`SELECT bank_reference FROM fake_bank_payments WHERE payout_id = $1`, [payoutId]);
    return rows[0]
      ? { status: 'PAID' as const, bankReference: rows[0].bank_reference as string }
      : { status: 'NOT_FOUND' as const };
  }

  /** For tests: what the bank saw for one payout. */
  async inspect(payoutId: string) {
    const { rows: [r] } = await this.db.query(
      `SELECT COALESCE((SELECT calls FROM fake_bank_calls WHERE payout_id = $1), 0) AS calls,
              (SELECT count(*) FROM fake_bank_payments WHERE payout_id = $1)::int AS times_paid`,
      [payoutId],
    );
    return { calls: r.calls as number, timesPaid: r.times_paid as number, paid: r.times_paid > 0 };
  }
}

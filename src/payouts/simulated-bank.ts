import { DbService } from '../db/db.service';
import { BankPayment } from './bank.client';

export type BankOutcome =
  | { outcome: 'paid'; bankReference: string }
  | { outcome: 'paid-but-response-lost'; bankReference: string }
  | { outcome: 'rejected'; reason: string }
  | { outcome: 'unavailable'; reason: string };

/**
 * The simulated bank itself: what a bank does when a payment arrives. It stands in for an
 * external system, so its state lives in its own tables and survives a crash of the API.
 * Used in-process by FakeBankClient and behind HTTP by the mock bank service.
 *
 * Behaviour is chosen by the destination string:
 *   "...reject..."   -> permanent rejection
 *   "...flaky..."    -> the first two calls fail, the third succeeds
 *   "...down..."     -> always unavailable (retries get exhausted)
 *   "...lost-ack..." -> pays on the first call, but the caller never gets the answer;
 *                       the retry must NOT pay a second time
 *   anything else    -> succeeds
 * FAKE_BANK_TRANSIENT_RATE (0..1) adds random failures on top.
 */
export class SimulatedBank {
  private readonly randomFailRate = Number(process.env.FAKE_BANK_TRANSIENT_RATE ?? 0);

  constructor(private readonly db: DbService) {}

  async pay(p: BankPayment): Promise<BankOutcome> {
    const { rows: [{ calls }] } = await this.db.query(
      `INSERT INTO fake_bank_calls (payout_id, calls) VALUES ($1, 1)
       ON CONFLICT (payout_id) DO UPDATE SET calls = fake_bank_calls.calls + 1
       RETURNING calls`,
      [p.payoutId],
    );
    await new Promise((r) => setTimeout(r, 20 + Math.random() * 30)); // processing time

    const existing = await this.status(p.payoutId);
    if (existing.status === 'PAID') return { outcome: 'paid', bankReference: existing.bankReference }; // idempotent

    if (p.destination.includes('reject')) return { outcome: 'rejected', reason: 'beneficiary account invalid' };
    if (p.destination.includes('down')) return { outcome: 'unavailable', reason: 'bank unavailable (503)' };
    if (p.destination.includes('flaky') && calls <= 2) return { outcome: 'unavailable', reason: 'bank timeout' };
    if (Math.random() < this.randomFailRate) return { outcome: 'unavailable', reason: 'random bank timeout' };

    const bankReference = `BANK-${p.payoutId.slice(0, 8).toUpperCase()}`;
    await this.db.query(
      `INSERT INTO fake_bank_payments (payout_id, amount, currency, destination, bank_reference)
       VALUES ($1, $2, $3, $4, $5) ON CONFLICT (payout_id) DO NOTHING`,
      [p.payoutId, p.amount, p.currency, p.destination, bankReference],
    );
    if (p.destination.includes('lost-ack') && calls === 1) return { outcome: 'paid-but-response-lost', bankReference };
    return { outcome: 'paid', bankReference };
  }

  async status(payoutId: string): Promise<{ status: 'PAID'; bankReference: string } | { status: 'NOT_FOUND' }> {
    const { rows } = await this.db.query(`SELECT bank_reference FROM fake_bank_payments WHERE payout_id = $1`, [payoutId]);
    return rows[0] ? { status: 'PAID', bankReference: rows[0].bank_reference } : { status: 'NOT_FOUND' };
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

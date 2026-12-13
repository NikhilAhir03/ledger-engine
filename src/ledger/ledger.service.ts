import { Injectable, NotFoundException, UnprocessableEntityException } from '@nestjs/common';
import { PoolClient } from 'pg';
import { EVENTS_TOPIC } from '../kafka/kafka.service';
import { currentTraceCarrier } from '../observability/trace';

export const WORLD_ACCOUNT_ID = '00000000-0000-4000-8000-000000000001';
export const PAYOUT_CLEARING_ACCOUNT_ID = '00000000-0000-4000-8000-000000000002';

export const SYSTEM_ACCOUNT_KINDS = ['world', 'payouts-clearing', 'fx'] as const;
export type SystemAccountKind = (typeof SYSTEM_ACCOUNT_KINDS)[number];

export interface Posting {
  fromAccountId: string;
  toAccountId: string;
  amount: number | string; // minor units
  currency: string;
  reference?: string | null;
  /** Unique per posting. Doubles as a guard: the same posting can never be written twice. */
  postingKey: string;
}

export interface OutboxEvent {
  aggregateType: string;
  aggregateId: string;
  eventType: string;
  payload: unknown;
  topic?: string;
}

/**
 * The only place that moves money. Must be called inside an open DB transaction,
 * so callers can combine a posting with their own state changes atomically.
 */
@Injectable()
export class LedgerService {
  async post(c: PoolClient, p: Posting) {
    if (p.fromAccountId === p.toAccountId) {
      throw new UnprocessableEntityException('cannot post to the same account');
    }
    const amount = BigInt(p.amount);
    const currency = p.currency.toUpperCase();

    // Lock both accounts in id order -> no deadlocks between opposite transfers.
    // FOR NO KEY UPDATE (not FOR UPDATE): we only change the balance, and this mode does not
    // conflict with the FOR KEY SHARE locks that foreign-key checks take on the account row.
    // With FOR UPDATE, two concurrent payouts of one account deadlock: each inserts its payout
    // row (key-share lock on the account) and then waits for the other to release it.
    const { rows: accounts } = await c.query(
      `SELECT id, currency, balance, allow_negative FROM accounts
        WHERE id = ANY($1::uuid[]) ORDER BY id FOR NO KEY UPDATE`,
      [[p.fromAccountId, p.toAccountId]],
    );
    const from = accounts.find((a) => a.id === p.fromAccountId);
    const to = accounts.find((a) => a.id === p.toAccountId);
    if (!from || !to) throw new NotFoundException('account not found');
    if (from.currency !== currency || to.currency !== currency) {
      throw new UnprocessableEntityException('currency mismatch');
    }
    if (!from.allow_negative && BigInt(from.balance) < amount) {
      throw new UnprocessableEntityException('insufficient funds');
    }

    const { rows: [txn] } = await c.query(
      `INSERT INTO transactions (idempotency_key, reference) VALUES ($1, $2) RETURNING id, created_at`,
      [p.postingKey, p.reference ?? null],
    );
    await c.query(
      `INSERT INTO entries (transaction_id, account_id, amount) VALUES ($1, $2, $3), ($1, $4, $5)`,
      [txn.id, from.id, (-amount).toString(), to.id, amount.toString()],
    );
    await c.query(`UPDATE accounts SET balance = balance - $2 WHERE id = $1`, [from.id, amount.toString()]);
    await c.query(`UPDATE accounts SET balance = balance + $2 WHERE id = $1`, [to.id, amount.toString()]);

    const posted = {
      transactionId: txn.id as string,
      fromAccountId: from.id as string,
      toAccountId: to.id as string,
      amount: amount.toString(),
      currency,
      reference: p.reference ?? null,
      createdAt: txn.created_at as Date,
    };
    // Every posting emits exactly one accounting fact. Read models are built from these.
    await this.emit(c, {
      aggregateType: 'transaction',
      aggregateId: posted.transactionId,
      eventType: 'ledger.posted',
      payload: posted,
    });
    return posted;
  }

  /**
   * The system account of a kind for one currency, created on first use:
   *   world            the outside world (deposits come from it, settled payouts go to it)
   *   payouts-clearing holds reserved money while a payout is with the bank
   *   fx               the conversion position of that currency
   */
  async systemAccount(c: PoolClient, kind: SystemAccountKind, currency: string): Promise<string> {
    const code = `${kind}:${currency}`;
    const find = () => c.query(`SELECT id FROM accounts WHERE system_code = $1`, [code]);
    const existing = await find();
    if (existing.rows[0]) return existing.rows[0].id;
    await c.query(
      `INSERT INTO accounts (name, currency, allow_negative, system_code) VALUES ($1, $2, $3, $1)
       ON CONFLICT (system_code) DO NOTHING`,
      [code, currency, kind !== 'payouts-clearing'],
    );
    return (await find()).rows[0].id;
  }

  /**
   * Locks several accounts in id order. Needed before a transaction makes more than one
   * posting: taking all locks up front in one global order is what prevents deadlocks.
   */
  async lockAccounts(c: PoolClient, ids: string[]) {
    await c.query(`SELECT id FROM accounts WHERE id = ANY($1::uuid[]) ORDER BY id FOR NO KEY UPDATE`, [ids]);
  }

  async emit(c: PoolClient, e: OutboxEvent) {
    await c.query(
      `INSERT INTO outbox (aggregate_type, aggregate_id, event_type, payload, topic, trace_context)
       VALUES ($1, $2, $3, $4, $5, $6)`,
      [e.aggregateType, e.aggregateId, e.eventType, e.payload, e.topic ?? EVENTS_TOPIC, currentTraceCarrier()],
    );
  }
}

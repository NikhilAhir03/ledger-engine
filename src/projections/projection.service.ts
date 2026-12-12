import { Injectable } from '@nestjs/common';
import { PoolClient } from 'pg';
import { DbService } from '../db/db.service';
import { EVENTS_TOPIC } from '../kafka/kafka.service';

export const PROJECTION_CONSUMER = 'account-projection';

export interface LedgerEvent {
  eventId: string;
  type: string;
  occurredAt?: string;
  data: any;
}

export type ApplyResult = 'applied' | 'duplicate' | 'ignored';

/**
 * Builds the account read models from `ledger.posted` events.
 *
 * Two properties make this safe with at-least-once, possibly out-of-order delivery:
 *  - idempotent: the event id is inserted into processed_events in the same transaction
 *    as the updates, so a redelivered event changes nothing;
 *  - commutative: every update is an addition, so the result does not depend on event order.
 */
@Injectable()
export class ProjectionService {
  constructor(private readonly db: DbService) {}

  apply(event: LedgerEvent): Promise<ApplyResult> {
    return this.db.tx((c) => this.applyInTx(c, event));
  }

  async applyInTx(c: PoolClient, event: LedgerEvent): Promise<ApplyResult> {
    const claimed = await c.query(
      `INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2)
       ON CONFLICT DO NOTHING RETURNING event_id`,
      [PROJECTION_CONSUMER, event.eventId],
    );
    if (claimed.rowCount === 0) return 'duplicate';
    if (event.type !== 'ledger.posted') return 'ignored';

    const d = event.data;
    const amount = BigInt(d.amount);
    const day = String(d.createdAt).slice(0, 10); // createdAt is an ISO-8601 UTC timestamp
    // Sorted by account id so concurrent consumers take row locks in the same order (no deadlocks).
    const legs = [
      { accountId: d.fromAccountId as string, delta: -amount },
      { accountId: d.toAccountId as string, delta: amount },
    ].sort((a, b) => (a.accountId < b.accountId ? -1 : 1));

    for (const leg of legs) {
      const credit = leg.delta > 0n ? leg.delta : 0n;
      const debit = leg.delta < 0n ? -leg.delta : 0n;
      await c.query(
        `INSERT INTO rm_account_balances AS r
                (account_id, currency, balance, credits_total, debits_total, entry_count, last_posted_at)
         VALUES ($1, $2, $3, $4, $5, 1, $6)
         ON CONFLICT (account_id) DO UPDATE SET
                balance        = r.balance + EXCLUDED.balance,
                credits_total  = r.credits_total + EXCLUDED.credits_total,
                debits_total   = r.debits_total + EXCLUDED.debits_total,
                entry_count    = r.entry_count + 1,
                last_posted_at = GREATEST(r.last_posted_at, EXCLUDED.last_posted_at),
                updated_at     = now()`,
        [leg.accountId, d.currency, leg.delta.toString(), credit.toString(), debit.toString(), d.createdAt],
      );
      await c.query(
        `INSERT INTO rm_account_daily AS r (account_id, day, credits, debits, entry_count)
         VALUES ($1, $2, $3, $4, 1)
         ON CONFLICT (account_id, day) DO UPDATE SET
                credits     = r.credits + EXCLUDED.credits,
                debits      = r.debits + EXCLUDED.debits,
                entry_count = r.entry_count + 1`,
        [leg.accountId, day, credit.toString(), debit.toString()],
      );
    }
    return 'applied';
  }

  /**
   * Throws the read models away and rebuilds them from the event log (the outbox table).
   * Safe to run while the consumer is live: the exclusive lock makes in-flight consumer
   * transactions finish first, and anything they apply afterwards is deduplicated.
   * Reads of the read model wait until the rebuild commits.
   */
  rebuild(): Promise<{ events: number; applied: number }> {
    return this.db.tx(async (c) => {
      await c.query(`LOCK TABLE processed_events, rm_account_balances, rm_account_daily IN ACCESS EXCLUSIVE MODE`);
      await c.query(`TRUNCATE rm_account_balances, rm_account_daily`);
      await c.query(`DELETE FROM processed_events WHERE consumer = $1`, [PROJECTION_CONSUMER]);

      let lastId = '0';
      let events = 0;
      let applied = 0;
      for (;;) {
        const { rows } = await c.query(
          `SELECT id, event_type, payload, created_at FROM outbox
            WHERE topic = $1 AND id > $2 ORDER BY id LIMIT 1000`,
          [EVENTS_TOPIC, lastId],
        );
        if (rows.length === 0) break;
        for (const r of rows) {
          const result = await this.applyInTx(c, { eventId: String(r.id), type: r.event_type, data: r.payload });
          events++;
          if (result === 'applied') applied++;
        }
        lastId = String(rows[rows.length - 1].id);
      }
      return { events, applied };
    });
  }
}

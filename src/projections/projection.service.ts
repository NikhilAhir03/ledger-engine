import { Injectable } from '@nestjs/common';
import { PoolClient } from 'pg';
import { DbService } from '../db/db.service';
import { EVENTS_TOPIC } from '../kafka/kafka.service';

export const PROJECTION_CONSUMER = 'account-projection';

const HOLD_EVENTS = ['hold.created', 'hold.captured', 'hold.released', 'hold.expired'];
export const isHoldEvent = (type: string) => HOLD_EVENTS.includes(type);

/** The events the read models are built from. A rebuild replays them, so the cleanup job must keep them. */
export const PROJECTED_EVENTS = ['ledger.posted', ...HOLD_EVENTS];

export interface LedgerEvent {
  eventId: string;
  type: string;
  occurredAt?: string;
  data: any;
}

export interface ApplyCounts {
  applied: number;   // ledger.posted and hold.* events that changed the read model
  duplicate: number; // events seen before (redelivery); skipped
  ignored: number;   // other event types; recorded as processed, no effect on these read models
}

const byString = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);

/**
 * Builds the account read models: balances and totals from `ledger.posted`, held money from `hold.*`.
 *
 * Two properties make this safe with at-least-once, possibly out-of-order delivery:
 *  - idempotent: event ids are inserted into processed_events in the same transaction
 *    as the updates, so a redelivered event changes nothing;
 *  - commutative: every update is an addition, so the result does not depend on event order.
 *
 * Events are applied in batches: one transaction claims the ids, sums the effect per account
 * in memory and writes each account row once. Rows are always written in sorted order, so
 * concurrent consumers take their locks in the same order and cannot deadlock.
 */
@Injectable()
export class ProjectionService {
  constructor(private readonly db: DbService) {}

  applyBatch(events: LedgerEvent[]): Promise<ApplyCounts> {
    return this.db.tx((c) => this.applyBatchInTx(c, events));
  }

  async applyBatchInTx(c: PoolClient, events: LedgerEvent[]): Promise<ApplyCounts> {
    const counts: ApplyCounts = { applied: 0, duplicate: 0, ignored: 0 };
    if (events.length === 0) return counts;

    const ids = [...new Set(events.map((e) => e.eventId))].sort((a, b) => (BigInt(a) < BigInt(b) ? -1 : 1));
    const { rows } = await c.query(
      `INSERT INTO processed_events (consumer, event_id)
       SELECT $1, id FROM unnest($2::bigint[]) WITH ORDINALITY AS t(id, n) ORDER BY n
       ON CONFLICT DO NOTHING RETURNING event_id`,
      [PROJECTION_CONSUMER, ids],
    );
    const fresh = new Set<string>(rows.map((r) => String(r.event_id)));

    const balances = new Map<string, { currency: string; balance: bigint; held: bigint; credits: bigint; debits: bigint; entries: number; last: string | null }>();
    const balanceOf = (accountId: string, currency: string) => {
      const b = balances.get(accountId) ?? { currency, balance: 0n, held: 0n, credits: 0n, debits: 0n, entries: 0, last: null };
      balances.set(accountId, b);
      return b;
    };
    const daily = new Map<string, { accountId: string; day: string; credits: bigint; debits: bigint; entries: number }>();

    for (const event of events) {
      if (!fresh.delete(event.eventId)) {
        counts.duplicate++; // processed earlier, or a second copy inside this batch
        continue;
      }
      const d = event.data;
      if (isHoldEvent(event.type)) {
        counts.applied++;
        // Not a posting: totals, entry count and the daily statement stay as they are.
        balanceOf(d.from_account_id, d.currency).held += BigInt(d.heldDelta);
        continue;
      }
      if (event.type !== 'ledger.posted') {
        counts.ignored++;
        continue;
      }
      counts.applied++;
      const amount = BigInt(d.amount);
      const postedAt = String(d.createdAt); // ISO-8601 UTC
      const day = postedAt.slice(0, 10);
      for (const [accountId, delta] of [[d.fromAccountId, -amount], [d.toAccountId, amount]] as Array<[string, bigint]>) {
        const credit = delta > 0n ? delta : 0n;
        const debit = delta < 0n ? -delta : 0n;

        const b = balanceOf(accountId, d.currency);
        b.balance += delta;
        b.credits += credit;
        b.debits += debit;
        b.entries += 1;
        if (b.last === null || postedAt > b.last) b.last = postedAt;

        const key = `${accountId}|${day}`;
        const s = daily.get(key) ?? { accountId, day, credits: 0n, debits: 0n, entries: 0 };
        s.credits += credit;
        s.debits += debit;
        s.entries += 1;
        daily.set(key, s);
      }
    }

    if (balances.size > 0) {
      const accounts = [...balances.keys()].sort(byString);
      const b = accounts.map((id) => balances.get(id)!);
      await c.query(
        `INSERT INTO rm_account_balances AS r
                (account_id, currency, balance, credits_total, debits_total, entry_count, last_posted_at, held)
         SELECT account_id, currency, balance, credits, debits, entries, last_posted_at, held
           FROM unnest($1::uuid[], $2::text[], $3::bigint[], $4::bigint[], $5::bigint[], $6::int[], $7::timestamptz[], $8::bigint[])
                WITH ORDINALITY AS t(account_id, currency, balance, credits, debits, entries, last_posted_at, held, n)
          ORDER BY n
         ON CONFLICT (account_id) DO UPDATE SET
                balance        = r.balance + EXCLUDED.balance,
                credits_total  = r.credits_total + EXCLUDED.credits_total,
                debits_total   = r.debits_total + EXCLUDED.debits_total,
                entry_count    = r.entry_count + EXCLUDED.entry_count,
                last_posted_at = GREATEST(r.last_posted_at, EXCLUDED.last_posted_at), -- ignores NULL
                held           = r.held + EXCLUDED.held,
                updated_at     = now()`,
        [
          accounts,
          b.map((x) => x.currency),
          b.map((x) => x.balance.toString()),
          b.map((x) => x.credits.toString()),
          b.map((x) => x.debits.toString()),
          b.map((x) => x.entries),
          b.map((x) => x.last),
          b.map((x) => x.held.toString()),
        ],
      );

      const keys = [...daily.keys()].sort(byString);
      const s = keys.map((k) => daily.get(k)!);
      await c.query(
        `INSERT INTO rm_account_daily AS r (account_id, day, credits, debits, entry_count)
         SELECT account_id, day, credits, debits, entries
           FROM unnest($1::uuid[], $2::date[], $3::bigint[], $4::bigint[], $5::int[])
                WITH ORDINALITY AS t(account_id, day, credits, debits, entries, n)
          ORDER BY n
         ON CONFLICT (account_id, day) DO UPDATE SET
                credits     = r.credits + EXCLUDED.credits,
                debits      = r.debits + EXCLUDED.debits,
                entry_count = r.entry_count + EXCLUDED.entry_count`,
        [
          s.map((x) => x.accountId),
          s.map((x) => x.day),
          s.map((x) => x.credits.toString()),
          s.map((x) => x.debits.toString()),
          s.map((x) => x.entries),
        ],
      );
    }
    return counts;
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
          `SELECT id, event_type, payload FROM outbox
            WHERE topic = $1 AND id > $2 ORDER BY id LIMIT 1000`,
          [EVENTS_TOPIC, lastId],
        );
        if (rows.length === 0) break;
        const counts = await this.applyBatchInTx(
          c,
          rows.map((r) => ({ eventId: String(r.id), type: r.event_type, data: r.payload })),
        );
        events += rows.length;
        applied += counts.applied;
        lastId = String(rows[rows.length - 1].id);
      }
      return { events, applied };
    });
  }
}

import { Controller, Get, NotFoundException, Param, ParseUUIDPipe } from '@nestjs/common';
import { Caller, Principal, canAccess, requireAdmin } from '../auth/principal';
import { DbService } from '../db/db.service';
import { EVENTS_TOPIC, KafkaService } from '../kafka/kafka.service';
import { ProjectionConsumer } from './projection.consumer';
import { PROJECTION_CONSUMER } from './projection.service';

/** Read side. Eventually consistent: it trails the write side by the outbox + Kafka delay. */
@Controller('read')
export class ReadModelController {
  constructor(
    private readonly db: DbService,
    private readonly kafka: KafkaService,
    private readonly consumer: ProjectionConsumer,
  ) {}

  private async assertAccess(id: string, caller: Principal) {
    const { rows } = await this.db.query(`SELECT owner FROM accounts WHERE id = $1`, [id]);
    if (!rows[0] || !canAccess(caller, rows[0].owner)) throw new NotFoundException('account not found');
  }

  @Get('accounts/:id/summary')
  async summary(@Param('id', ParseUUIDPipe) id: string, @Caller() caller: Principal) {
    await this.assertAccess(id, caller);
    const { rows } = await this.db.query(
      `SELECT account_id, currency, balance::text AS balance, held::text AS held,
              (balance - held)::text AS available, credits_total::text AS credits_total,
              debits_total::text AS debits_total, entry_count, last_posted_at, updated_at
         FROM rm_account_balances WHERE account_id = $1`,
      [id],
    );
    if (!rows[0]) throw new NotFoundException('no projected activity for this account yet');
    return rows[0];
  }

  @Get('accounts/:id/daily')
  async daily(@Param('id', ParseUUIDPipe) id: string, @Caller() caller: Principal) {
    await this.assertAccess(id, caller);
    const { rows } = await this.db.query(
      `SELECT to_char(day, 'YYYY-MM-DD') AS day, credits::text AS credits, debits::text AS debits, entry_count
         FROM rm_account_daily WHERE account_id = $1 ORDER BY day DESC LIMIT 90`,
      [id],
    );
    return rows;
  }

  /** Lag and consistency of the read side. mismatchedAccounts must be 0 whenever pendingEvents is 0. */
  @Get('status')
  async status(@Caller() caller: Principal) {
    requireAdmin(caller);
    const { rows: [r] } = await this.db.query(
      `SELECT
         (SELECT count(*) FROM outbox WHERE published_at IS NULL)::int AS unpublished_events,
         (SELECT count(*) FROM outbox o
           WHERE o.topic = $1
             AND NOT EXISTS (SELECT 1 FROM processed_events p WHERE p.consumer = $2 AND p.event_id = o.id))::int AS pending_events,
         (SELECT count(*) FROM accounts a
            LEFT JOIN rm_account_balances b ON b.account_id = a.id
           WHERE a.balance <> COALESCE(b.balance, 0) OR a.held <> COALESCE(b.held, 0))::int AS mismatched_accounts`,
      [EVENTS_TOPIC, PROJECTION_CONSUMER],
    );
    return {
      kafkaEnabled: this.kafka.enabled,
      unpublishedEvents: r.unpublished_events,
      pendingEvents: r.pending_events,
      mismatchedAccounts: r.mismatched_accounts,
      consumer: this.consumer.stats,
    };
  }
}

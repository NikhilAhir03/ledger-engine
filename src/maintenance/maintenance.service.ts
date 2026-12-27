import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { DbService } from '../db/db.service';
import { PROJECTED_EVENTS } from '../projections/projection.service';

/**
 * Deletes rows that are no longer needed, so the tables do not grow forever.
 *
 *  - idempotency keys older than IDEMPOTENCY_RETENTION_HOURS (default 24). A retry that arrives
 *    later is still refused: the unique key on the transaction / payout turns it into a 409.
 *  - published outbox events older than OUTBOX_RETENTION_DAYS (default 7), except PROJECTED_EVENTS
 *    (`ledger.posted` and `hold.*`). Those are the event log the read models are rebuilt from;
 *    they grow with the ledger itself.
 *
 * An advisory lock makes sure only one instance cleans up at a time.
 */
@Injectable()
export class MaintenanceService implements OnModuleInit, OnModuleDestroy {
  private readonly log = new Logger(MaintenanceService.name);
  private timer?: NodeJS.Timeout;
  private inFlight: Promise<unknown> = Promise.resolve();

  constructor(private readonly db: DbService) {}

  onModuleInit() {
    const everyMs = Number(process.env.MAINTENANCE_INTERVAL_MS ?? 3_600_000);
    if (everyMs <= 0) return;
    this.timer = setInterval(() => {
      this.inFlight = this.run().catch((err) => this.log.error(`cleanup failed: ${(err as Error).message}`));
    }, everyMs);
  }

  async onModuleDestroy() {
    if (this.timer) clearInterval(this.timer);
    await this.inFlight;
  }

  /** Returns what was deleted, or undefined if another instance is cleaning up right now. */
  run(): Promise<{ idempotencyKeys: number; outboxEvents: number } | undefined> {
    const keyHours = Math.floor(Number(process.env.IDEMPOTENCY_RETENTION_HOURS ?? 24));
    const outboxDays = Math.floor(Number(process.env.OUTBOX_RETENTION_DAYS ?? 7));
    return this.db.tx(async (c) => {
      const { rows: [{ locked }] } = await c.query(`SELECT pg_try_advisory_xact_lock(7234002) AS locked`);
      if (!locked) return undefined;
      const keys = await c.query(
        `DELETE FROM idempotency_keys WHERE created_at < now() - make_interval(hours => $1)`,
        [keyHours],
      );
      const events = await c.query(
        `DELETE FROM outbox
          WHERE published_at < now() - make_interval(days => $1) AND event_type <> ALL($2::text[])`,
        [outboxDays, PROJECTED_EVENTS],
      );
      const deleted = { idempotencyKeys: keys.rowCount ?? 0, outboxEvents: events.rowCount ?? 0 };
      if (deleted.idempotencyKeys || deleted.outboxEvents) {
        this.log.log(`cleanup: ${deleted.idempotencyKeys} idempotency keys, ${deleted.outboxEvents} outbox events deleted`);
      }
      return deleted;
    });
  }
}

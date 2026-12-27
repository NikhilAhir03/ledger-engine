import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { DbService } from '../db/db.service';
import { HoldsService } from './holds.service';

const BATCH_SIZE = 20;

/**
 * Gives expired holds back to the payer. Runs in every replica: each hold is closed in its own
 * transaction under a row lock (SKIP LOCKED), so it is closed exactly once, and one hold that
 * cannot be closed does not stop the others.
 *
 * A hold cannot be captured after expires_at even while this worker is behind or switched off;
 * see HoldsService.capture. The worker only decides when the payer gets the money back.
 */
@Injectable()
export class HoldExpiryWorker implements OnModuleInit, OnModuleDestroy {
  private readonly log = new Logger(HoldExpiryWorker.name);
  private timer?: NodeJS.Timeout;
  private inFlight: Promise<void> = Promise.resolve();
  private running = false;
  private stopped = false;

  constructor(
    private readonly db: DbService,
    private readonly holds: HoldsService,
  ) {}

  onModuleInit() {
    const everyMs = Number(process.env.HOLD_EXPIRY_POLL_MS ?? 1000);
    if (everyMs <= 0) {
      this.log.log('hold expiry disabled (HOLD_EXPIRY_POLL_MS=0)');
      return;
    }
    this.timer = setInterval(() => {
      if (!this.running) this.inFlight = this.tick();
    }, everyMs);
  }

  async onModuleDestroy() {
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    await this.inFlight; // finish the current batch before the DB pool closes
  }

  private async tick() {
    this.running = true;
    try {
      // Keep going while there is progress, so a backlog drains at full speed.
      while (!this.stopped && (await this.expireBatch()) > 0) {
        /* next batch */
      }
    } catch (err) {
      this.log.error(`tick failed: ${(err as Error).message}`);
    } finally {
      this.running = false;
    }
  }

  /** Returns how many holds this replica closed. */
  private async expireBatch(): Promise<number> {
    const { rows } = await this.db.query(
      `SELECT id FROM holds WHERE status = 'ACTIVE' AND expires_at <= now() ORDER BY expires_at LIMIT ${BATCH_SIZE}`,
    );
    const results = await Promise.allSettled(rows.map((r) => this.holds.expire(r.id)));
    for (const r of results) {
      // The hold stays ACTIVE and is tried again on the next tick.
      if (r.status === 'rejected') this.log.error(`hold expiry failed: ${(r.reason as Error).message}`);
    }
    return results.filter((r) => r.status === 'fulfilled' && r.value).length;
  }
}

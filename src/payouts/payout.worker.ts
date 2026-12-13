import { Inject, Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { PoolClient } from 'pg';
import { DbService } from '../db/db.service';
import { DLQ_TOPIC } from '../kafka/kafka.service';
import { LedgerService } from '../ledger/ledger.service';
import { bankCallsTotal, payoutsFinalizedTotal } from '../observability/metrics';
import { TraceCarrier, withSpanFrom } from '../observability/trace';
import { BANK_CLIENT, BankClient, PermanentBankError, TransientBankError } from './bank.client';
import { PAYOUT_COLUMNS } from './payouts.service';

interface ClaimedPayout {
  id: string;
  account_id: string;
  amount: string;
  currency: string;
  destination: string;
  attempts: number;
  trace_context: TraceCarrier | null;
}

/**
 * Saga orchestrator for payouts.
 * - Claims due payouts with a lease (locked_until) so several workers can run safely.
 * - Calls the bank OUTSIDE any DB transaction (never hold row locks across a network call).
 * - Finalizes (settle or reverse) in a DB transaction that re-checks status, so a payout
 *   can only ever be finalized once, even if two workers race after a lease expires.
 */
@Injectable()
export class PayoutWorker implements OnModuleInit, OnModuleDestroy {
  private readonly log = new Logger(PayoutWorker.name);
  private timer?: NodeJS.Timeout;
  private inFlight: Promise<void> = Promise.resolve();
  private running = false;

  private readonly maxAttempts = Number(process.env.PAYOUT_MAX_ATTEMPTS ?? 5);
  private readonly baseBackoffMs = Number(process.env.PAYOUT_BACKOFF_BASE_MS ?? 1000);
  private readonly maxBackoffMs = Number(process.env.PAYOUT_BACKOFF_MAX_MS ?? 60_000);
  private readonly leaseSeconds = Number(process.env.PAYOUT_LEASE_SECONDS ?? 30);
  private readonly bankTimeoutMs = Number(process.env.PAYOUT_BANK_TIMEOUT_MS ?? 10_000);

  constructor(
    private readonly db: DbService,
    private readonly ledger: LedgerService,
    @Inject(BANK_CLIENT) private readonly bank: BankClient,
  ) {}

  onModuleInit() {
    if (process.env.PAYOUT_WORKER_ENABLED === 'false') {
      this.log.log('payout worker disabled');
      return;
    }
    // While a worker waits for the bank, nobody else may pick the payout up.
    if (this.bankTimeoutMs >= this.leaseSeconds * 1000) {
      throw new Error('PAYOUT_BANK_TIMEOUT_MS must be shorter than PAYOUT_LEASE_SECONDS');
    }
    this.timer = setInterval(() => {
      if (!this.running) this.inFlight = this.tick();
    }, Number(process.env.PAYOUT_POLL_MS ?? 250));
    this.log.log(`payout worker started (maxAttempts=${this.maxAttempts}, baseBackoff=${this.baseBackoffMs}ms)`);
  }

  async onModuleDestroy() {
    if (this.timer) clearInterval(this.timer);
    await this.inFlight; // let in-flight bank calls finish before the DB pool closes
  }

  private async tick() {
    this.running = true;
    try {
      const { rows } = await this.db.query(
        `UPDATE payouts
            SET locked_until = now() + make_interval(secs => $1), attempts = attempts + 1, updated_at = now()
          WHERE id IN (
                SELECT id FROM payouts
                 WHERE status = 'RESERVED' AND next_attempt_at <= now()
                   AND (locked_until IS NULL OR locked_until < now())
                 ORDER BY next_attempt_at LIMIT 20
                 FOR UPDATE SKIP LOCKED)
        RETURNING id, account_id, amount::text AS amount, currency, destination, attempts, trace_context`,
        [this.leaseSeconds],
      );
      // Each attempt continues the trace of the request that created the payout.
      const results = await Promise.allSettled(
        rows.map((p: ClaimedPayout) =>
          withSpanFrom(p.trace_context, 'payout attempt', { 'payout.id': p.id, 'payout.attempt': p.attempts }, () => this.process(p)),
        ),
      );
      for (const r of results) {
        // The payout stays RESERVED; it is retried when its lease expires.
        if (r.status === 'rejected') this.log.error(`payout processing failed: ${(r.reason as Error).message}`);
      }
    } catch (err) {
      this.log.error(`tick failed: ${(err as Error).message}`);
    } finally {
      this.running = false;
    }
  }

  private async process(p: ClaimedPayout) {
    let bankReference: string;
    try {
      ({ bankReference } = await this.withTimeout(
        this.bank.send({ payoutId: p.id, amount: p.amount, currency: p.currency, destination: p.destination }),
      ));
    } catch (err) {
      const message = (err as Error).message;
      if (err instanceof PermanentBankError) {
        bankCallsTotal.inc({ outcome: 'permanent_error' });
        return this.reverse(p, `rejected by bank: ${message}`, false);
      }
      bankCallsTotal.inc({ outcome: 'transient_error' });
      return p.attempts >= this.maxAttempts ? this.giveUp(p, message) : this.scheduleRetry(p, message);
    }
    bankCallsTotal.inc({ outcome: 'ok' });
    // If this throws (e.g. database down) the payout stays RESERVED and is retried after the
    // lease expires; the bank call is idempotent, so the retry cannot pay twice.
    await this.settle(p, bankReference);
  }

  /** A bank that does not answer in time is treated like a timeout from the bank: retry later. */
  private withTimeout<T>(call: Promise<T>): Promise<T> {
    let timer: NodeJS.Timeout;
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new TransientBankError(`no answer from the bank within ${this.bankTimeoutMs}ms`)), this.bankTimeoutMs);
    });
    call.catch(() => undefined); // a late failure of the abandoned call must not become an unhandled rejection
    return Promise.race([call, timeout]).finally(() => clearTimeout(timer));
  }

  /** Saga step 3a: clearing -> world. */
  private async settle(p: ClaimedPayout, bankReference: string) {
    const done = await this.db.tx(async (c) => {
      if (!(await this.lockIfReserved(c, p.id))) return false;
      await this.ledger.post(c, {
        fromAccountId: await this.ledger.systemAccount(c, 'payouts-clearing', p.currency),
        toAccountId: await this.ledger.systemAccount(c, 'world', p.currency),
        amount: p.amount,
        currency: p.currency,
        reference: `payout:${p.id}:settle`,
        postingKey: `payout-settle:${p.id}`,
      });
      const { rows: [payout] } = await c.query(
        `UPDATE payouts SET status = 'SETTLED', bank_reference = $2, locked_until = NULL,
                failure_reason = NULL, updated_at = now()
          WHERE id = $1 RETURNING ${PAYOUT_COLUMNS}`,
        [p.id, bankReference],
      );
      await this.ledger.emit(c, { aggregateType: 'payout', aggregateId: p.id, eventType: 'payout.settled', payload: payout });
      return true;
    });
    if (!done) return;
    payoutsFinalizedTotal.inc({ status: 'SETTLED' });
    this.log.log(`payout ${p.id} settled (${bankReference}) after ${p.attempts} attempt(s)`);
  }

  /** Saga step 3b (compensation): clearing -> user. */
  private async reverse(p: ClaimedPayout, reason: string, deadLetter: boolean) {
    const done = await this.db.tx(async (c) => {
      if (!(await this.lockIfReserved(c, p.id))) return false;
      await this.ledger.post(c, {
        fromAccountId: await this.ledger.systemAccount(c, 'payouts-clearing', p.currency),
        toAccountId: p.account_id,
        amount: p.amount,
        currency: p.currency,
        reference: `payout:${p.id}:reverse`,
        postingKey: `payout-reverse:${p.id}`,
      });
      const { rows: [payout] } = await c.query(
        `UPDATE payouts SET status = 'REVERSED', failure_reason = $2, locked_until = NULL, updated_at = now()
          WHERE id = $1 RETURNING ${PAYOUT_COLUMNS}`,
        [p.id, reason],
      );
      await this.ledger.emit(c, { aggregateType: 'payout', aggregateId: p.id, eventType: 'payout.reversed', payload: payout });
      if (deadLetter) {
        await this.ledger.emit(c, {
          aggregateType: 'payout', aggregateId: p.id, eventType: 'payout.dead_lettered', payload: payout, topic: DLQ_TOPIC,
        });
      }
      return true;
    });
    if (!done) return;
    payoutsFinalizedTotal.inc({ status: 'REVERSED' });
    this.log.warn(`payout ${p.id} reversed: ${reason}`);
  }

  /**
   * Retries exhausted. The last error was transient, so the bank MAY have paid and the
   * response got lost. Ask the bank before refunding; reversing a paid payout loses money.
   */
  private async giveUp(p: ClaimedPayout, lastError: string) {
    let status;
    try {
      status = await this.withTimeout(this.bank.getStatus(p.id));
    } catch (err) {
      // Can't tell what happened: park it for a human and alert via the DLQ. Money stays in clearing.
      const parked = await this.db.tx(async (c) => {
        if (!(await this.lockIfReserved(c, p.id))) return false;
        const { rows: [payout] } = await c.query(
          `UPDATE payouts SET next_attempt_at = 'infinity', locked_until = NULL, updated_at = now(),
                  failure_reason = $2 WHERE id = $1 RETURNING ${PAYOUT_COLUMNS}`,
          [p.id, `needs manual reconciliation: ${lastError}; status check failed: ${(err as Error).message}`],
        );
        await this.ledger.emit(c, {
          aggregateType: 'payout', aggregateId: p.id, eventType: 'payout.needs_reconciliation', payload: payout, topic: DLQ_TOPIC,
        });
        return true;
      });
      if (parked) {
        payoutsFinalizedTotal.inc({ status: 'NEEDS_RECONCILIATION' });
        this.log.error(`payout ${p.id} parked for manual reconciliation`);
      }
      return;
    }
    if (status.status === 'PAID') return this.settle(p, status.bankReference);
    return this.reverse(p, `retries exhausted after ${p.attempts} attempts: ${lastError}`, true);
  }

  private async scheduleRetry(p: ClaimedPayout, lastError: string) {
    // Exponential backoff with jitter, so a recovering bank isn't hit by every retry at once.
    const exp = Math.min(this.baseBackoffMs * 2 ** (p.attempts - 1), this.maxBackoffMs);
    const delayMs = Math.round(exp / 2 + Math.random() * (exp / 2));
    await this.db.query(
      `UPDATE payouts SET next_attempt_at = now() + make_interval(secs => $2::double precision / 1000),
              locked_until = NULL, failure_reason = $3, updated_at = now()
        WHERE id = $1 AND status = 'RESERVED'`,
      [p.id, delayMs, `attempt ${p.attempts} failed: ${lastError}`],
    );
    this.log.debug(`payout ${p.id} retry in ${delayMs}ms (${lastError})`);
  }

  private async lockIfReserved(c: PoolClient, id: string) {
    const { rows } = await c.query(`SELECT status FROM payouts WHERE id = $1 FOR UPDATE`, [id]);
    return rows[0]?.status === 'RESERVED';
  }
}

import { ConflictException, ForbiddenException, Injectable, NotFoundException, UnprocessableEntityException } from '@nestjs/common';
import { PoolClient } from 'pg';
import { Principal, canAccess, scopedKey } from '../auth/principal';
import { claimIdempotencyKey, hashRequest, rethrowExpiredKey, saveIdempotentResponse } from '../common/idempotency';
import { DbService } from '../db/db.service';
import { LedgerService } from '../ledger/ledger.service';
import { holdsTotal } from '../observability/metrics';

export interface HoldInput {
  fromAccountId: string;
  toAccountId: string;
  amount: number; // minor units
  currency: string;
  reference?: string;
  expiresInSeconds?: number;
}

export interface CaptureInput {
  amount: number; // minor units
  /** Close the hold with this capture and give the rest back to the payer. */
  final?: boolean;
}

interface Hold {
  id: string;
  from_account_id: string;
  to_account_id: string;
  amount: string;
  captured_amount: string;
  currency: string;
  reference: string | null;
  status: 'ACTIVE' | 'CAPTURED' | 'RELEASED' | 'EXPIRED';
  expires_at: Date;
}

const HOLD_COLUMNS = `id, from_account_id, to_account_id, amount::text AS amount, captured_amount::text AS captured_amount,
  currency, reference, status, expires_at, created_at, updated_at`;

const remainingOf = (hold: Hold) => BigInt(hold.amount) - BigInt(hold.captured_amount);

/**
 * Payment holds: authorize now, capture (move the money) or release later.
 *
 *   ACTIVE ── capture of the full rest, or a final capture ──▶ CAPTURED
 *          ── release by the payee ─────────────────────────▶ RELEASED
 *          ── expires_at passed (HoldExpiryWorker) ─────────▶ EXPIRED
 *
 * Invariant: accounts.held is always the sum of (amount - captured_amount) over the ACTIVE holds
 * of that account. Every change of a hold and of `held` happens in one database transaction.
 *
 * Lock order, the same everywhere so that nothing can deadlock: first the hold row, then the
 * accounts in id order.
 */
@Injectable()
export class HoldsService {
  private readonly defaultTtlSeconds = Number(process.env.HOLD_DEFAULT_TTL_SECONDS ?? 604_800);

  constructor(
    private readonly db: DbService,
    private readonly ledger: LedgerService,
  ) {}

  async create(input: HoldInput, clientKey: string, caller: Principal) {
    const idempotencyKey = scopedKey(caller, clientKey);
    const result = await this.db.tx(async (c) => {
      const { rows: accounts } = await c.query(
        `SELECT id, owner, currency, system_code FROM accounts WHERE id = ANY($1::uuid[])`,
        [[input.fromAccountId, input.toAccountId]],
      );
      const from = accounts.find((a) => a.id === input.fromAccountId);
      const to = accounts.find((a) => a.id === input.toAccountId);
      if (!from) throw new NotFoundException('account not found');
      if (!canAccess(caller, from.owner)) throw new ForbiddenException('you can only hold money on your own accounts');
      const { replay } = await claimIdempotencyKey(c, idempotencyKey, hashRequest('hold', input));
      if (replay) return replay;

      if (!to) throw new NotFoundException('account not found');
      if (from.id === to.id) throw new UnprocessableEntityException('payer and payee must be different accounts');
      if (from.system_code || to.system_code) throw new UnprocessableEntityException('system accounts cannot take part in a hold');
      const currency = input.currency.toUpperCase();
      if (from.currency !== currency || to.currency !== currency) throw new UnprocessableEntityException('currency mismatch');

      const { rows: [hold] } = await c.query(
        `INSERT INTO holds (idempotency_key, from_account_id, to_account_id, amount, currency, reference, expires_at)
         VALUES ($1, $2, $3, $4, $5, $6, now() + make_interval(secs => $7)) RETURNING ${HOLD_COLUMNS}`,
        [idempotencyKey, from.id, to.id, input.amount, currency, input.reference ?? null, input.expiresInSeconds ?? this.defaultTtlSeconds],
      );
      // Check and reserve in one statement: it waits for the row lock and then sees the latest values.
      const { rowCount: reserved } = await c.query(
        `UPDATE accounts SET held = held + $2 WHERE id = $1 AND balance - held >= $2`,
        [from.id, hold.amount],
      );
      if (!reserved) throw new UnprocessableEntityException('insufficient funds');

      await this.emit(c, 'hold.created', hold, BigInt(hold.amount));
      await saveIdempotentResponse(c, idempotencyKey, hold);
      return hold;
    }).catch(rethrowExpiredKey);
    if (!('replayed' in result)) holdsTotal.inc({ action: 'created' });
    return result;
  }

  async capture(id: string, input: CaptureInput, clientKey: string, caller: Principal) {
    const idempotencyKey = scopedKey(caller, clientKey);
    const result = await this.db.tx(async (c) => {
      await this.assertPayee(c, id, caller);
      // The hold id is part of the hash: the same key on another hold is a different request.
      // Replayed before the status check: a retry of the capture that closed the hold must get
      // its original answer, not "this hold is closed".
      const { replay } = await claimIdempotencyKey(c, idempotencyKey, hashRequest(`hold-capture:${id}`, input));
      if (replay) return replay;

      const hold = await this.lockHold(c, id);
      if (hold.status !== 'ACTIVE') throw new ConflictException(`this hold is ${hold.status}`);
      if (await this.isOverdue(c, id)) throw new ConflictException('this hold has expired');

      const amount = BigInt(input.amount);
      const remaining = remainingOf(hold);
      if (amount > remaining) throw new UnprocessableEntityException(`only ${remaining} of this hold is left to capture`);
      const closes = input.final === true || amount === remaining;
      const unheld = closes ? remaining : amount;

      // Both accounts are locked up front, in id order. Un-holding first would lock the payer
      // alone, and LedgerService.post then wants both: a deadlock with an opposite transfer.
      await this.ledger.lockAccounts(c, [hold.from_account_id, hold.to_account_id]);
      await c.query(`UPDATE accounts SET held = held - $2 WHERE id = $1`, [hold.from_account_id, unheld.toString()]);
      const posted = await this.ledger.post(c, {
        fromAccountId: hold.from_account_id,
        toAccountId: hold.to_account_id,
        amount: input.amount,
        currency: hold.currency,
        reference: `hold:${hold.id}:capture`,
        // Derived from the client's key, so a retry that arrives after the stored response was
        // cleaned up hits the unique key instead of capturing a second time.
        postingKey: `hold-capture:${idempotencyKey}`,
      });
      const { rows: [updated] } = await c.query(
        `UPDATE holds SET captured_amount = captured_amount + $2, status = $3, updated_at = now()
          WHERE id = $1 RETURNING ${HOLD_COLUMNS}`,
        [hold.id, input.amount, closes ? 'CAPTURED' : 'ACTIVE'],
      );
      await this.emit(c, 'hold.captured', updated, -unheld, { transactionId: posted.transactionId, capturedNow: posted.amount });
      const response = { ...posted, hold: updated };
      await saveIdempotentResponse(c, idempotencyKey, response);
      return response;
    }).catch(rethrowExpiredKey);
    if (!('replayed' in result)) holdsTotal.inc({ action: 'captured' });
    return result;
  }

  /** Gives the open rest back to the payer. Needs no Idempotency-Key: releasing twice changes nothing. */
  async release(id: string, caller: Principal) {
    const { hold, released } = await this.db.tx(async (c) => {
      await this.assertPayee(c, id, caller);
      const current = await this.lockHold(c, id);
      if (current.status === 'RELEASED') return { hold: current, released: false };
      if (current.status !== 'ACTIVE') throw new ConflictException(`this hold is ${current.status}`);
      return { hold: await this.close(c, current, 'RELEASED'), released: true };
    });
    if (released) holdsTotal.inc({ action: 'released' });
    return hold;
  }

  /** Closes one overdue hold. False if it is not overdue any more, or another replica is on it. */
  async expire(id: string): Promise<boolean> {
    const expired = await this.db.tx(async (c) => {
      const { rows: [hold] } = await c.query(
        `SELECT ${HOLD_COLUMNS} FROM holds
          WHERE id = $1 AND status = 'ACTIVE' AND expires_at <= now() FOR UPDATE SKIP LOCKED`,
        [id],
      );
      if (!hold) return false;
      await this.close(c, hold, 'EXPIRED');
      return true;
    });
    if (expired) holdsTotal.inc({ action: 'expired' });
    return expired;
  }

  async get(id: string, caller: Principal) {
    const { rows: [row] } = await this.db.query(
      `SELECT ${HOLD_COLUMNS},
              (SELECT owner FROM accounts a WHERE a.id = holds.from_account_id) AS payer,
              (SELECT owner FROM accounts a WHERE a.id = holds.to_account_id) AS payee
         FROM holds WHERE id = $1`,
      [id],
    );
    if (!row || !(canAccess(caller, row.payer) || canAccess(caller, row.payee))) throw new NotFoundException('hold not found');
    const { payer: _payer, payee: _payee, ...hold } = row;
    return hold;
  }

  /** Only the payee may capture or release. If the payer could release, a hold would guarantee nothing. */
  private async assertPayee(c: PoolClient, id: string, caller: Principal) {
    const { rows: [row] } = await c.query(
      `SELECT a.owner FROM holds h JOIN accounts a ON a.id = h.to_account_id WHERE h.id = $1`, [id],
    );
    if (!row) throw new NotFoundException('hold not found');
    if (!canAccess(caller, row.owner)) throw new ForbiddenException('only the payee can capture or release a hold');
  }

  private async lockHold(c: PoolClient, id: string): Promise<Hold> {
    const { rows } = await c.query(`SELECT ${HOLD_COLUMNS} FROM holds WHERE id = $1 FOR UPDATE`, [id]);
    return rows[0];
  }

  /**
   * Must run after lockHold, as its own statement. now() is the start of the transaction, and
   * inside the SELECT ... FOR UPDATE even clock_timestamp() is evaluated before the lock wait.
   * Either way a capture that waited past expires_at would still go through.
   */
  private async isOverdue(c: PoolClient, id: string): Promise<boolean> {
    const { rows } = await c.query(`SELECT expires_at <= clock_timestamp() AS overdue FROM holds WHERE id = $1`, [id]);
    return rows[0].overdue;
  }

  private async close(c: PoolClient, hold: Hold, status: 'RELEASED' | 'EXPIRED'): Promise<Hold> {
    const rest = remainingOf(hold);
    await c.query(`UPDATE accounts SET held = held - $2 WHERE id = $1`, [hold.from_account_id, rest.toString()]);
    const { rows: [closed] } = await c.query(
      `UPDATE holds SET status = $2, updated_at = now() WHERE id = $1 RETURNING ${HOLD_COLUMNS}`,
      [hold.id, status],
    );
    await this.emit(c, status === 'RELEASED' ? 'hold.released' : 'hold.expired', closed, -rest);
    return closed;
  }

  /** `heldDelta` is what the event adds to the payer's held amount, so the read side only ever adds. */
  private emit(c: PoolClient, eventType: string, hold: Hold, heldDelta: bigint, extra: object = {}) {
    return this.ledger.emit(c, {
      aggregateType: 'hold',
      aggregateId: hold.id,
      eventType,
      payload: { ...hold, ...extra, heldDelta: heldDelta.toString() },
    });
  }
}

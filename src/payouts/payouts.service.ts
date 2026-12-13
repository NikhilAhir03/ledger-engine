import { ConflictException, ForbiddenException, Injectable, NotFoundException } from '@nestjs/common';
import { Principal, canAccess, scopedKey } from '../auth/principal';
import { claimIdempotencyKey, hashRequest, rethrowExpiredKey, saveIdempotentResponse } from '../common/idempotency';
import { DbService } from '../db/db.service';
import { LedgerService } from '../ledger/ledger.service';
import { payoutsCreatedTotal } from '../observability/metrics';
import { currentTraceCarrier } from '../observability/trace';

export interface PayoutInput {
  accountId: string;
  amount: number;
  currency: string;
  destination: string;
}

export const PAYOUT_COLUMNS = `id, account_id, amount::text AS amount, currency, destination, status, attempts,
  next_attempt_at, bank_reference, failure_reason, created_at, updated_at`;

@Injectable()
export class PayoutsService {
  constructor(
    private readonly db: DbService,
    private readonly ledger: LedgerService,
  ) {}

  /** Saga step 1: reserve the funds and record the payout, atomically. The worker does the rest. */
  async create(input: PayoutInput, clientKey: string, caller: Principal) {
    const idempotencyKey = scopedKey(caller, clientKey);
    const result = await this.db.tx(async (c) => {
      const { rows: [account] } = await c.query(`SELECT owner FROM accounts WHERE id = $1`, [input.accountId]);
      if (!account) throw new NotFoundException('account not found');
      if (!canAccess(caller, account.owner)) throw new ForbiddenException('you can only pay out from your own accounts');
      const { replay } = await claimIdempotencyKey(c, idempotencyKey, hashRequest('payout', input));
      if (replay) return replay;

      const currency = input.currency.toUpperCase();
      const { rows: [payout] } = await c.query(
        `INSERT INTO payouts (idempotency_key, account_id, amount, currency, destination, status, trace_context)
         VALUES ($1, $2, $3, $4, $5, 'RESERVED', $6) RETURNING ${PAYOUT_COLUMNS}`,
        [idempotencyKey, input.accountId, input.amount, currency, input.destination, currentTraceCarrier()],
      );
      await this.ledger.post(c, {
        fromAccountId: input.accountId,
        toAccountId: await this.ledger.systemAccount(c, 'payouts-clearing', currency),
        amount: input.amount,
        currency,
        reference: `payout:${payout.id}:reserve`,
        postingKey: `payout-reserve:${payout.id}`,
      });
      await this.ledger.emit(c, {
        aggregateType: 'payout',
        aggregateId: payout.id,
        eventType: 'payout.reserved',
        payload: payout,
      });
      await saveIdempotentResponse(c, idempotencyKey, payout);
      return payout;
    }).catch(rethrowExpiredKey);
    payoutsCreatedTotal.inc({ result: 'replayed' in result ? 'replayed' : 'reserved' });
    return result;
  }

  async retryParked(id: string) {
    const { rows } = await this.db.query(
      `UPDATE payouts
          SET attempts = 0, next_attempt_at = now(), locked_until = NULL, updated_at = now(),
              failure_reason = 'retry requested by an operator'
        WHERE id = $1 AND status = 'RESERVED' AND next_attempt_at = 'infinity'
        RETURNING ${PAYOUT_COLUMNS}`,
      [id],
    );
    if (rows[0]) return rows[0];
    const exists = await this.db.query(`SELECT 1 FROM payouts WHERE id = $1`, [id]);
    if (!exists.rowCount) throw new NotFoundException('payout not found');
    throw new ConflictException('this payout is not waiting for manual reconciliation');
  }

  async get(id: string, caller: Principal) {
    const { rows } = await this.db.query(
      `SELECT ${PAYOUT_COLUMNS}, (SELECT owner FROM accounts a WHERE a.id = payouts.account_id) AS owner
         FROM payouts WHERE id = $1`,
      [id],
    );
    if (!rows[0] || !canAccess(caller, rows[0].owner)) throw new NotFoundException('payout not found');
    const { owner: _owner, ...payout } = rows[0];
    return payout;
  }
}

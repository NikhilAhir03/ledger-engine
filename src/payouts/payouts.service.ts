import { Injectable, NotFoundException } from '@nestjs/common';
import { claimIdempotencyKey, hashRequest, rethrowExpiredKey, saveIdempotentResponse } from '../common/idempotency';
import { DbService } from '../db/db.service';
import { LedgerService, PAYOUT_CLEARING_ACCOUNT_ID } from '../ledger/ledger.service';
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
  async create(input: PayoutInput, idempotencyKey: string) {
    const result = await this.db.tx(async (c) => {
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
        toAccountId: PAYOUT_CLEARING_ACCOUNT_ID,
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

  async get(id: string) {
    const { rows } = await this.db.query(`SELECT ${PAYOUT_COLUMNS} FROM payouts WHERE id = $1`, [id]);
    if (!rows[0]) throw new NotFoundException('payout not found');
    return rows[0];
  }
}

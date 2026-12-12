import { Injectable } from '@nestjs/common';
import { claimIdempotencyKey, hashRequest, rethrowExpiredKey, saveIdempotentResponse } from '../common/idempotency';
import { DbService } from '../db/db.service';
import { LedgerService } from '../ledger/ledger.service';
import { transfersTotal } from '../observability/metrics';

export interface TransferInput {
  fromAccountId: string;
  toAccountId: string;
  amount: number; // minor units
  currency: string;
  reference?: string;
}

@Injectable()
export class TransfersService {
  constructor(
    private readonly db: DbService,
    private readonly ledger: LedgerService,
  ) {}

  async transfer(input: TransferInput, idempotencyKey: string) {
    const result = await this.db.tx(async (c) => {
      const { replay } = await claimIdempotencyKey(c, idempotencyKey, hashRequest('transfer', input));
      if (replay) return replay;

      const response = await this.ledger.post(c, { ...input, postingKey: `transfer:${idempotencyKey}` });
      // Outbox event in the SAME transaction: it exists if and only if the money moved.
      await this.ledger.emit(c, {
        aggregateType: 'transaction',
        aggregateId: response.transactionId,
        eventType: 'transfer.completed',
        payload: response,
      });
      await saveIdempotentResponse(c, idempotencyKey, response);
      return response;
    }).catch(rethrowExpiredKey);
    // Counted after commit, so a rolled-back request is never counted.
    transfersTotal.inc({ result: 'replayed' in result ? 'replayed' : 'completed' });
    return result;
  }
}

import { ForbiddenException, Injectable, NotFoundException, UnprocessableEntityException } from '@nestjs/common';
import { Principal, canAccess, scopedKey } from '../auth/principal';
import { claimIdempotencyKey, hashRequest, rethrowExpiredKey, saveIdempotentResponse } from '../common/idempotency';
import { DbService } from '../db/db.service';
import { LedgerService } from '../ledger/ledger.service';
import { fxTransfersTotal } from '../observability/metrics';

export interface FxTransferInput {
  fromAccountId: string;
  toAccountId: string;
  amount: number; // minor units of the source currency
  reference?: string;
}

/** Decimal places of the minor unit. Everything not listed has 2 (paise, cents). */
const MINOR_UNIT_DIGITS: Record<string, number> = {
  JPY: 0, KRW: 0, VND: 0, CLP: 0, ISK: 0, UGX: 0,
  BHD: 3, KWD: 3, OMR: 3, JOD: 3, TND: 3,
};
const digits = (currency: string) => MINOR_UNIT_DIGITS[currency] ?? 2;

/**
 * Moves money between accounts of different currencies.
 *
 * A ledger never adds INR to USD, so a conversion is two postings in one transaction,
 * each balanced in its own currency:
 *     sender (INR)  ->  fx:INR          the amount the sender gives
 *     fx:USD        ->  receiver (USD)  the converted amount
 * The fx accounts are the house's position per currency; their balances show how much of
 * each currency was bought and sold. The converted amount is rounded down to a whole minor
 * unit, so rounding never creates money.
 */
@Injectable()
export class FxService {
  /** Reference rates are not published on weekends and holidays, hence four days by default. */
  private readonly maxFeedAgeHours = Number(process.env.FX_RATE_MAX_AGE_HOURS ?? 96);

  constructor(
    private readonly db: DbService,
    private readonly ledger: LedgerService,
  ) {}

  async setRate(base: string, quote: string, rate: string) {
    const { rows } = await this.db.query(
      `INSERT INTO fx_rates (base, quote, rate) VALUES ($1, $2, $3)
       ON CONFLICT (base, quote) DO UPDATE SET rate = EXCLUDED.rate, updated_at = now(), source = 'manual'
       RETURNING base, quote, rate::text AS rate, source, updated_at`,
      [base, quote, rate],
    );
    return rows[0];
  }

  async rates() {
    return (await this.db.query(`SELECT base, quote, rate::text AS rate, source, updated_at FROM fx_rates ORDER BY base, quote`)).rows;
  }

  /** Removes a rate. For a manual rate this hands the pair back to the feed. */
  async deleteRate(base: string, quote: string) {
    const { rowCount } = await this.db.query(`DELETE FROM fx_rates WHERE base = $1 AND quote = $2`, [base, quote]);
    if (!rowCount) throw new NotFoundException(`no exchange rate for ${base}/${quote}`);
    return { deleted: `${base}/${quote}` };
  }

  async convert(input: FxTransferInput, clientKey: string, caller: Principal) {
    const idempotencyKey = scopedKey(caller, clientKey);
    const result = await this.db.tx(async (c) => {
      const { rows: accounts } = await c.query(
        `SELECT id, currency, owner FROM accounts WHERE id = ANY($1::uuid[])`,
        [[input.fromAccountId, input.toAccountId]],
      );
      const from = accounts.find((a) => a.id === input.fromAccountId);
      const to = accounts.find((a) => a.id === input.toAccountId);
      if (!from || !to) throw new NotFoundException('account not found');
      if (!canAccess(caller, from.owner)) throw new ForbiddenException('you can only move money out of your own accounts');
      if (from.currency === to.currency) {
        throw new UnprocessableEntityException(`both accounts are in ${from.currency}; use POST /transfers`);
      }

      const { replay } = await claimIdempotencyKey(c, idempotencyKey, hashRequest('fx-transfer', input));
      if (replay) return replay;

      // Exact decimal arithmetic in the database: amount (minor) x rate, adjusted for the
      // difference in minor-unit digits, rounded down.
      const { rows: [quote] } = await c.query(
        `SELECT rate::text AS rate, source, EXTRACT(EPOCH FROM now() - updated_at) / 3600 AS age_hours,
                floor($1::numeric * rate * power(10::numeric, $2::int))::text AS converted
           FROM fx_rates WHERE base = $3 AND quote = $4`,
        [input.amount, digits(to.currency) - digits(from.currency), from.currency, to.currency],
      );
      if (!quote) throw new UnprocessableEntityException(`no exchange rate for ${from.currency}/${to.currency}`);
      // A feed that stopped updating must not make us convert at an old price.
      if (quote.source === 'feed' && this.maxFeedAgeHours > 0 && Number(quote.age_hours) > this.maxFeedAgeHours) {
        throw new UnprocessableEntityException(
          `the ${from.currency}/${to.currency} rate is ${Math.floor(Number(quote.age_hours))} hours old; conversions wait until the feed delivers a fresh one`,
        );
      }
      if (BigInt(quote.converted) < 1n) throw new UnprocessableEntityException('amount is too small to convert');

      const fxFrom = await this.ledger.systemAccount(c, 'fx', from.currency);
      const fxTo = await this.ledger.systemAccount(c, 'fx', to.currency);
      // Four accounts, two postings: take every lock first, in id order, so two opposite
      // conversions cannot deadlock on the fx accounts.
      await this.ledger.lockAccounts(c, [from.id, to.id, fxFrom, fxTo]);

      const reference = input.reference ?? `fx ${from.currency}/${to.currency} @ ${quote.rate}`;
      const debit = await this.ledger.post(c, {
        fromAccountId: from.id, toAccountId: fxFrom, amount: input.amount, currency: from.currency,
        reference, postingKey: `fx:${idempotencyKey}:debit`,
      });
      const credit = await this.ledger.post(c, {
        fromAccountId: fxTo, toAccountId: to.id, amount: quote.converted, currency: to.currency,
        reference, postingKey: `fx:${idempotencyKey}:credit`,
      });

      const response = {
        debitTransactionId: debit.transactionId,
        creditTransactionId: credit.transactionId,
        fromAccountId: from.id,
        toAccountId: to.id,
        sourceAmount: debit.amount,
        sourceCurrency: from.currency,
        targetAmount: credit.amount,
        targetCurrency: to.currency,
        rate: quote.rate,
        reference,
        createdAt: debit.createdAt,
      };
      await this.ledger.emit(c, {
        aggregateType: 'fx_transfer',
        aggregateId: debit.transactionId,
        eventType: 'fx.converted',
        payload: response,
      });
      await saveIdempotentResponse(c, idempotencyKey, response);
      return response;
    }).catch(rethrowExpiredKey);
    fxTransfersTotal.inc({
      pair: `${result.sourceCurrency}/${result.targetCurrency}`,
      result: 'replayed' in result ? 'replayed' : 'completed',
    });
    return result;
  }
}

import { BadRequestException, Body, Controller, Get, Headers, HttpCode, Param, ParseUUIDPipe, Post } from '@nestjs/common';
import { IsInt, IsPositive, IsString, IsUUID, Length, Max, MaxLength } from 'class-validator';
import { Caller, Principal, requireAdmin } from '../auth/principal';
import { DbService } from '../db/db.service';
import { SimulatedBank } from './simulated-bank';
import { PayoutsService } from './payouts.service';

class CreatePayoutDto {
  @IsUUID() accountId: string;
  @IsInt() @IsPositive() @Max(Number.MAX_SAFE_INTEGER) amount: number;
  @IsString() @Length(3, 3) currency: string;
  @IsString() @MaxLength(100) destination: string;
}

@Controller()
export class PayoutsController {
  constructor(
    private readonly payouts: PayoutsService,
    private readonly db: DbService,
  ) {}

  /** 202: funds are reserved now; the bank transfer happens asynchronously. Poll GET /payouts/:id or consume Kafka events. */
  @Post('payouts')
  @HttpCode(202)
  create(@Body() dto: CreatePayoutDto, @Caller() caller: Principal, @Headers('idempotency-key') key?: string) {
    if (!key || key.length > 200) throw new BadRequestException('Idempotency-Key header is required (max 200 chars)');
    return this.payouts.create(dto, key, caller);
  }

  @Get('payouts/:id')
  get(@Param('id', ParseUUIDPipe) id: string, @Caller() caller: Principal) {
    return this.payouts.get(id, caller);
  }

  /**
   * Hands a payout that is parked for manual reconciliation back to the worker, e.g. after a
   * bank outage. Safe to repeat: the bank call is idempotent on the payout id. Admin only.
   */
  @Post('payouts/:id/retry')
  @HttpCode(200)
  retry(@Param('id', ParseUUIDPipe) id: string, @Caller() caller: Principal) {
    requireAdmin(caller);
    return this.payouts.retryParked(id);
  }

  /** What the simulated bank saw for a payout (the tests use it to prove no double payment). Admin only. */
  @Get('fake-bank/payments/:payoutId')
  fakeBankPayment(@Param('payoutId', ParseUUIDPipe) payoutId: string, @Caller() caller: Principal) {
    requireAdmin(caller);
    return new SimulatedBank(this.db).inspect(payoutId);
  }
}

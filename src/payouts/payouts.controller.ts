import { BadRequestException, Body, Controller, Get, Headers, HttpCode, Inject, Param, ParseUUIDPipe, Post } from '@nestjs/common';
import { IsInt, IsPositive, IsString, IsUUID, Length, Max, MaxLength } from 'class-validator';
import { Caller, Principal, requireAdmin } from '../auth/principal';
import { BANK_CLIENT, BankClient, FakeBankClient } from './bank.client';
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
    @Inject(BANK_CLIENT) private readonly bank: BankClient,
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

  /** Debug view of what the simulated bank saw for a payout (used by the tests to prove no double payment). */
  @Get('fake-bank/payments/:payoutId')
  fakeBankPayment(@Param('payoutId', ParseUUIDPipe) payoutId: string, @Caller() caller: Principal) {
    requireAdmin(caller);
    if (!(this.bank instanceof FakeBankClient)) throw new BadRequestException('fake bank not in use');
    return this.bank.inspect(payoutId);
  }
}

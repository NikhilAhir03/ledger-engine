import { BadRequestException, Body, Controller, Get, Headers, HttpCode, Param, Post, Put } from '@nestjs/common';
import { IsInt, IsOptional, IsPositive, IsString, IsUUID, Matches, Max, MaxLength } from 'class-validator';
import { Caller, Principal, requireAdmin } from '../auth/principal';
import { FxService } from './fx.service';

class SetRateDto {
  /** Decimal string, so no precision is lost on the way in: "0.012", "83.25". */
  @Matches(/^\d{1,12}(\.\d{1,12})?$/, { message: 'rate must be a positive decimal string, e.g. "0.012"' }) rate: string;
}

class FxTransferDto {
  @IsUUID() fromAccountId: string;
  @IsUUID() toAccountId: string;
  @IsInt() @IsPositive() @Max(Number.MAX_SAFE_INTEGER) amount: number;
  @IsOptional() @IsString() @MaxLength(200) reference?: string;
}

@Controller()
export class FxController {
  constructor(private readonly fx: FxService) {}

  @Get('fx-rates')
  rates() {
    return this.fx.rates();
  }

  /** Sets how many units of `quote` one unit of `base` buys. Each direction is set separately. Admin only. */
  @Put('fx-rates/:base/:quote')
  setRate(@Param('base') base: string, @Param('quote') quote: string, @Body() dto: SetRateDto, @Caller() caller: Principal) {
    requireAdmin(caller);
    const [b, q] = [base.toUpperCase(), quote.toUpperCase()];
    if (!/^[A-Z]{3}$/.test(b) || !/^[A-Z]{3}$/.test(q) || b === q) throw new BadRequestException('base and quote must be two different 3-letter currency codes');
    if (Number(dto.rate) <= 0) throw new BadRequestException('rate must be greater than zero');
    return this.fx.setRate(b, q, dto.rate);
  }

  @Post('fx-transfers')
  @HttpCode(201)
  convert(@Body() dto: FxTransferDto, @Caller() caller: Principal, @Headers('idempotency-key') key?: string) {
    if (!key || key.length > 200) throw new BadRequestException('Idempotency-Key header is required (max 200 chars)');
    return this.fx.convert(dto, key, caller);
  }
}

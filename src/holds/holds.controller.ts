import { BadRequestException, Body, Controller, Get, Headers, HttpCode, Param, ParseUUIDPipe, Post } from '@nestjs/common';
import { IsBoolean, IsInt, IsOptional, IsPositive, IsString, IsUUID, Length, Max, MaxLength } from 'class-validator';
import { Caller, Principal } from '../auth/principal';
import { HoldsService } from './holds.service';

const MAX_TTL_SECONDS = 30 * 24 * 3600;

class CreateHoldDto {
  @IsUUID() fromAccountId: string;
  @IsUUID() toAccountId: string;
  @IsInt() @IsPositive() @Max(Number.MAX_SAFE_INTEGER) amount: number;
  @IsString() @Length(3, 3) currency: string;
  @IsOptional() @IsString() @MaxLength(200) reference?: string;
  @IsOptional() @IsInt() @IsPositive() @Max(MAX_TTL_SECONDS) expiresInSeconds?: number;
}

class CaptureHoldDto {
  @IsInt() @IsPositive() @Max(Number.MAX_SAFE_INTEGER) amount: number;
  @IsOptional() @IsBoolean() final?: boolean;
}

function requireKey(key?: string): string {
  if (!key || key.length > 200) throw new BadRequestException('Idempotency-Key header is required (max 200 chars)');
  return key;
}

@Controller()
export class HoldsController {
  constructor(private readonly holds: HoldsService) {}

  /** Reserves money on the payer's account. Nothing moves until the payee captures. */
  @Post('holds')
  @HttpCode(201)
  create(@Body() dto: CreateHoldDto, @Caller() caller: Principal, @Headers('idempotency-key') key?: string) {
    return this.holds.create(dto, requireKey(key), caller);
  }

  /** Visible to the payer and to the payee. */
  @Get('holds/:id')
  get(@Param('id', ParseUUIDPipe) id: string, @Caller() caller: Principal) {
    return this.holds.get(id, caller);
  }

  /** Moves held money to the payee. Several partial captures are allowed; `final` returns the rest. */
  @Post('holds/:id/captures')
  @HttpCode(201)
  capture(
    @Param('id', ParseUUIDPipe) id: string,
    @Body() dto: CaptureHoldDto,
    @Caller() caller: Principal,
    @Headers('idempotency-key') key?: string,
  ) {
    return this.holds.capture(id, dto, requireKey(key), caller);
  }

  @Post('holds/:id/release')
  @HttpCode(200)
  release(@Param('id', ParseUUIDPipe) id: string, @Caller() caller: Principal) {
    return this.holds.release(id, caller);
  }
}

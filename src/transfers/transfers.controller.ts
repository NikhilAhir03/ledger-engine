import { BadRequestException, Body, Controller, Headers, HttpCode, Post } from '@nestjs/common';
import { IsInt, IsOptional, IsPositive, IsString, IsUUID, Length, Max, MaxLength } from 'class-validator';
import { Caller, Principal } from '../auth/principal';
import { TransfersService } from './transfers.service';

class TransferDto {
  @IsUUID() fromAccountId: string;
  @IsUUID() toAccountId: string;
  @IsInt() @IsPositive() @Max(Number.MAX_SAFE_INTEGER) amount: number;
  @IsString() @Length(3, 3) currency: string;
  @IsOptional() @IsString() @MaxLength(200) reference?: string;
}

@Controller('transfers')
export class TransfersController {
  constructor(private readonly transfers: TransfersService) {}

  @Post()
  @HttpCode(201)
  create(@Body() dto: TransferDto, @Caller() caller: Principal, @Headers('idempotency-key') key?: string) {
    if (!key || key.length > 200) {
      throw new BadRequestException('Idempotency-Key header is required (max 200 chars)');
    }
    return this.transfers.transfer(dto, key, caller);
  }
}

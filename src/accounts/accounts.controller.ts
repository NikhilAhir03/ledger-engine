import { Body, Controller, Get, NotFoundException, Param, ParseUUIDPipe, Post } from '@nestjs/common';
import { IsString, Length, MaxLength } from 'class-validator';
import { DbService } from '../db/db.service';

class CreateAccountDto {
  @IsString() @MaxLength(100) name: string;
  @IsString() @Length(3, 3) currency: string;
}

@Controller('accounts')
export class AccountsController {
  constructor(private readonly db: DbService) {}

  @Post()
  async create(@Body() dto: CreateAccountDto) {
    const { rows } = await this.db.query(
      `INSERT INTO accounts (name, currency) VALUES ($1, $2)
       RETURNING id, name, currency, balance::text AS balance, created_at`,
      [dto.name, dto.currency.toUpperCase()],
    );
    return rows[0];
  }

  @Get(':id')
  async get(@Param('id', ParseUUIDPipe) id: string) {
    const { rows } = await this.db.query(
      `SELECT id, name, currency, balance::text AS balance, created_at FROM accounts WHERE id = $1`,
      [id],
    );
    if (!rows[0]) throw new NotFoundException('account not found');
    return rows[0];
  }

  /** Account statement: every entry, newest first (keyset pagination via ?before=<entryId> is a good next step). */
  @Get(':id/entries')
  async entries(@Param('id', ParseUUIDPipe) id: string) {
    const { rows } = await this.db.query(
      `SELECT e.id, e.transaction_id, e.amount::text AS amount, t.reference, e.created_at
         FROM entries e JOIN transactions t ON t.id = e.transaction_id
        WHERE e.account_id = $1
        ORDER BY e.id DESC LIMIT 100`,
      [id],
    );
    return rows;
  }
}

import { Body, Controller, ForbiddenException, Get, NotFoundException, Param, ParseUUIDPipe, Post } from '@nestjs/common';
import { IsOptional, IsString, Matches, MaxLength } from 'class-validator';
import { Caller, Principal, canAccess, requireAdmin } from '../auth/principal';
import { DbService } from '../db/db.service';
import { LedgerService, SYSTEM_ACCOUNT_KINDS, SystemAccountKind } from '../ledger/ledger.service';

class CreateAccountDto {
  @IsString() @MaxLength(100) name: string;
  @Matches(/^[A-Za-z]{3}$/, { message: 'currency must be a 3-letter code' }) currency: string;
  /** Admin keys may create an account for a client. Client keys always create their own accounts. */
  @IsOptional() @IsString() @MaxLength(100) owner?: string;
}

/** held: reserved by active holds. available: what can be spent. */
const ACCOUNT_COLUMNS = `id, name, currency, balance::text AS balance, held::text AS held,
  (balance - held)::text AS available, owner, created_at`;

@Controller()
export class AccountsController {
  constructor(
    private readonly db: DbService,
    private readonly ledger: LedgerService,
  ) {}

  @Post('accounts')
  async create(@Body() dto: CreateAccountDto, @Caller() caller: Principal) {
    if (!caller.admin && dto.owner !== undefined && dto.owner !== caller.id) {
      throw new ForbiddenException('you can only create accounts for yourself');
    }
    const owner = caller.admin ? dto.owner ?? null : caller.id;
    const { rows } = await this.db.query(
      `INSERT INTO accounts (name, currency, owner) VALUES ($1, $2, $3) RETURNING ${ACCOUNT_COLUMNS}`,
      [dto.name, dto.currency.toUpperCase(), owner],
    );
    return rows[0];
  }

  @Get('accounts/:id')
  async get(@Param('id', ParseUUIDPipe) id: string, @Caller() caller: Principal) {
    const { rows } = await this.db.query(`SELECT ${ACCOUNT_COLUMNS} FROM accounts WHERE id = $1`, [id]);
    // Someone else's account looks exactly like a missing one.
    if (!rows[0] || !canAccess(caller, rows[0].owner)) throw new NotFoundException('account not found');
    return rows[0];
  }

  /** Account statement: the last 100 entries, newest first. */
  @Get('accounts/:id/entries')
  async entries(@Param('id', ParseUUIDPipe) id: string, @Caller() caller: Principal) {
    await this.get(id, caller);
    const { rows } = await this.db.query(
      `SELECT e.id, e.transaction_id, e.amount::text AS amount, t.reference, e.created_at
         FROM entries e JOIN transactions t ON t.id = e.transaction_id
        WHERE e.account_id = $1
        ORDER BY e.id DESC LIMIT 100`,
      [id],
    );
    return rows;
  }

  /** The system account of a kind and currency (e.g. world/USD for deposits), created on first use. Admin only. */
  @Get('system-accounts/:kind/:currency')
  async systemAccount(@Param('kind') kind: string, @Param('currency') currency: string, @Caller() caller: Principal) {
    requireAdmin(caller);
    if (!SYSTEM_ACCOUNT_KINDS.includes(kind as SystemAccountKind) || !/^[A-Za-z]{3}$/.test(currency)) {
      throw new NotFoundException(`unknown system account ${kind}/${currency}`);
    }
    const id = await this.db.tx((c) => this.ledger.systemAccount(c, kind as SystemAccountKind, currency.toUpperCase()));
    return (await this.db.query(`SELECT ${ACCOUNT_COLUMNS}, system_code FROM accounts WHERE id = $1`, [id])).rows[0];
  }
}

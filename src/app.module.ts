import { Module } from '@nestjs/common';
import { AccountsController } from './accounts/accounts.controller';
import { DbModule } from './db/db.module';
import { LedgerService } from './ledger/ledger.service';
import { OutboxRelay } from './outbox/outbox.relay';
import { BANK_CLIENT, FakeBankClient } from './payouts/bank.client';
import { PayoutWorker } from './payouts/payout.worker';
import { PayoutsController } from './payouts/payouts.controller';
import { PayoutsService } from './payouts/payouts.service';
import { TransfersController } from './transfers/transfers.controller';
import { TransfersService } from './transfers/transfers.service';

@Module({
  imports: [DbModule],
  controllers: [AccountsController, TransfersController, PayoutsController],
  providers: [
    LedgerService,
    TransfersService,
    PayoutsService,
    PayoutWorker,
    OutboxRelay,
    // Swap FakeBankClient for a real bank/PSP client (Razorpay X, Cashfree, Stripe...) behind the same interface.
    { provide: BANK_CLIENT, useClass: FakeBankClient },
  ],
})
export class AppModule {}

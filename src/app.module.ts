import { Module } from '@nestjs/common';
import { AccountsController } from './accounts/accounts.controller';
import { DbModule } from './db/db.module';
import { KafkaService } from './kafka/kafka.service';
import { LedgerService } from './ledger/ledger.service';
import { OpsController } from './observability/ops.controller';
import { OutboxRelay } from './outbox/outbox.relay';
import { BANK_CLIENT, FakeBankClient } from './payouts/bank.client';
import { PayoutWorker } from './payouts/payout.worker';
import { PayoutsController } from './payouts/payouts.controller';
import { PayoutsService } from './payouts/payouts.service';
import { ProjectionConsumer } from './projections/projection.consumer';
import { ProjectionService } from './projections/projection.service';
import { ReadModelController } from './projections/read-model.controller';
import { TransfersController } from './transfers/transfers.controller';
import { TransfersService } from './transfers/transfers.service';

@Module({
  imports: [DbModule],
  controllers: [AccountsController, TransfersController, PayoutsController, ReadModelController, OpsController],
  providers: [
    LedgerService,
    TransfersService,
    PayoutsService,
    PayoutWorker,
    KafkaService,
    OutboxRelay,
    ProjectionService,
    ProjectionConsumer,
    // Swap FakeBankClient for a real bank/PSP client (Razorpay X, Cashfree, Stripe...) behind the same interface.
    { provide: BANK_CLIENT, useClass: FakeBankClient },
  ],
})
export class AppModule {}

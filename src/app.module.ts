import { Module } from '@nestjs/common';
import { APP_GUARD } from '@nestjs/core';
import { AccountsController } from './accounts/accounts.controller';
import { ApiKeyGuard } from './auth/api-key.guard';
import { DbModule } from './db/db.module';
import { FxController } from './fx/fx.controller';
import { FxService } from './fx/fx.service';
import { KafkaService } from './kafka/kafka.service';
import { LedgerService } from './ledger/ledger.service';
import { MaintenanceService } from './maintenance/maintenance.service';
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
  controllers: [AccountsController, TransfersController, PayoutsController, FxController, ReadModelController, OpsController],
  providers: [
    LedgerService,
    TransfersService,
    FxService,
    PayoutsService,
    PayoutWorker,
    KafkaService,
    OutboxRelay,
    ProjectionService,
    ProjectionConsumer,
    MaintenanceService,
    { provide: APP_GUARD, useClass: ApiKeyGuard },
    // Swap FakeBankClient for a real bank/PSP client (Razorpay X, Cashfree, Stripe...) behind the same interface.
    { provide: BANK_CLIENT, useClass: FakeBankClient },
  ],
})
export class AppModule {}

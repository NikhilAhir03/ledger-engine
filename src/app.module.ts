import { Module } from '@nestjs/common';
import { APP_GUARD } from '@nestjs/core';
import { AccountsController } from './accounts/accounts.controller';
import { ApiKeyGuard } from './auth/api-key.guard';
import { DbModule } from './db/db.module';
import { FxController } from './fx/fx.controller';
import { FxFeedService } from './fx/fx-feed';
import { FxService } from './fx/fx.service';
import { HoldExpiryWorker } from './holds/hold-expiry.worker';
import { HoldsController } from './holds/holds.controller';
import { HoldsService } from './holds/holds.service';
import { KafkaService } from './kafka/kafka.service';
import { LedgerService } from './ledger/ledger.service';
import { MaintenanceService } from './maintenance/maintenance.service';
import { OpsController } from './observability/ops.controller';
import { OutboxRelay } from './outbox/outbox.relay';
import { DbService } from './db/db.service';
import { BANK_CLIENT, FakeBankClient, HttpBankClient } from './payouts/bank.client';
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
  controllers: [AccountsController, TransfersController, HoldsController, PayoutsController, FxController, ReadModelController, OpsController],
  providers: [
    LedgerService,
    TransfersService,
    HoldsService,
    HoldExpiryWorker,
    FxService,
    FxFeedService,
    PayoutsService,
    PayoutWorker,
    KafkaService,
    OutboxRelay,
    ProjectionService,
    ProjectionConsumer,
    MaintenanceService,
    { provide: APP_GUARD, useClass: ApiKeyGuard },
// BANK_URL set: talk to a bank over HTTP (the mock bank service, or a real provider behind the
    // same client). Not set: the simulated bank runs inside this process.
    {
      provide: BANK_CLIENT,
      inject: [DbService],
      useFactory: (db: DbService) => (process.env.BANK_URL ? new HttpBankClient() : new FakeBankClient(db)),
    },
  ],
})
export class AppModule {}

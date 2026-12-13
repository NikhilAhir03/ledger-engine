import 'dotenv/config';
import './tracing'; // must stay before every other import, see tracing.ts
import 'reflect-metadata';
import { ValidationPipe } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { httpMetrics } from './observability/metrics';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  app.use(httpMetrics);
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, forbidNonWhitelisted: true, transform: true }));
  // SIGTERM: stop the workers, stop accepting requests and finish the running ones, then close
  // the database pool (see DbService) and exit.
  app.enableShutdownHooks();
  // Safety net: if that ever gets stuck, exit anyway before the orchestrator has to kill the process.
  const deadlineMs = Number(process.env.SHUTDOWN_TIMEOUT_MS ?? 25_000);
  for (const signal of ['SIGTERM', 'SIGINT'] as const) {
    process.once(signal, () => {
      setTimeout(() => {
        console.error(`shutdown did not finish within ${deadlineMs} ms, exiting`);
        process.exit(1);
      }, deadlineMs).unref();
    });
  }
  await app.listen(Number(process.env.PORT ?? 3000));
}
bootstrap();

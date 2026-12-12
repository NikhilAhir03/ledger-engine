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
  app.enableShutdownHooks();
  await app.listen(Number(process.env.PORT ?? 3000));
}
bootstrap();

import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { Consumer, KafkaMessage } from 'kafkajs';
import { EVENTS_TOPIC, KafkaService } from '../kafka/kafka.service';
import { projectionEventsTotal } from '../observability/metrics';
import { LedgerEvent, ProjectionService } from './projection.service';

/**
 * Kafka consumer that feeds the read models.
 * The offset is committed only after the handler returns, so a crash re-delivers the
 * message (at-least-once) and ProjectionService deduplicates it.
 */
@Injectable()
export class ProjectionConsumer implements OnModuleInit, OnModuleDestroy {
  private readonly log = new Logger(ProjectionConsumer.name);
  private consumer?: Consumer;
  private stopped = false;
  readonly stats = { applied: 0, duplicate: 0, ignored: 0, invalid: 0 };

  constructor(
    private readonly kafka: KafkaService,
    private readonly projection: ProjectionService,
  ) {}

  onModuleInit() {
    if (!this.kafka.enabled) {
      this.log.log('projection consumer disabled (KAFKA_ENABLED=false)');
      return;
    }
    void this.kafka.startWithRetry('projection consumer', () => this.start(), () => this.stopped);
  }

  private async start() {
    await this.kafka.ensureTopics();
    const consumer = this.kafka.client.consumer({ groupId: 'ledger-account-projection' });
    try {
      await consumer.connect();
      await consumer.subscribe({ topic: EVENTS_TOPIC, fromBeginning: true });
      await consumer.run({ eachMessage: ({ message }) => this.handle(message) });
    } catch (err) {
      await consumer.disconnect().catch(() => undefined);
      throw err;
    }
    this.consumer = consumer;
  }

  private async handle(message: KafkaMessage) {
    const event = this.parse(message);
    if (!event) {
      // A message that can never be parsed must not block the partition forever.
      this.stats.invalid++;
      projectionEventsTotal.inc({ result: 'invalid' });
      this.log.error(`skipping invalid message at offset ${message.offset}`);
      return;
    }
    // If this throws (e.g. database down), kafkajs retries the same message: nothing is lost.
    const result = await this.projection.apply(event);
    this.stats[result]++;
    projectionEventsTotal.inc({ result });
  }

  private parse(message: KafkaMessage): LedgerEvent | undefined {
    try {
      const event = JSON.parse(message.value?.toString() ?? '');
      if (typeof event?.eventId !== 'string' || !/^\d+$/.test(event.eventId) || typeof event?.type !== 'string') {
        return undefined;
      }
      if (event.type === 'ledger.posted') {
        const d = event.data;
        const valid =
          d && typeof d.fromAccountId === 'string' && typeof d.toAccountId === 'string' &&
          /^\d+$/.test(String(d.amount)) && typeof d.currency === 'string' && typeof d.createdAt === 'string';
        if (!valid) return undefined;
      }
      return event;
    } catch {
      return undefined;
    }
  }

  async onModuleDestroy() {
    this.stopped = true;
    await this.consumer?.disconnect();
  }
}

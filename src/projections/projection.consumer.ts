import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { Consumer, KafkaMessage } from 'kafkajs';
import { EVENTS_TOPIC, KafkaService } from '../kafka/kafka.service';
import { projectionEventsTotal } from '../observability/metrics';
import { SpanKind, endSpans, startSpanFrom } from '../observability/trace';
import { LedgerEvent, ProjectionService, isHoldEvent } from './projection.service';

const CHUNK = 500; // events per database transaction

/**
 * Kafka consumer that feeds the read models.
 * Offsets are committed only after a batch was applied, so a crash re-delivers messages
 * (at-least-once) and ProjectionService deduplicates them.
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
    const sessionTimeout = this.kafka.sessionTimeoutMs;
    const consumer = this.kafka.client.consumer({
      groupId: 'ledger-account-projection',
      sessionTimeout,
      heartbeatInterval: Math.floor(sessionTimeout / 3),
    });
    try {
      await consumer.connect();
      await consumer.subscribe({ topic: EVENTS_TOPIC, fromBeginning: true });
      await consumer.run({
        eachBatch: async ({ batch, heartbeat }) => {
          for (let i = 0; i < batch.messages.length; i += CHUNK) {
            await this.handle(batch.messages.slice(i, i + CHUNK));
            await heartbeat();
          }
        },
      });
    } catch (err) {
      await consumer.disconnect().catch(() => undefined);
      throw err;
    }
    this.consumer = consumer;
  }

  /**
   * Applies a chunk of messages in one database transaction. If this throws (e.g. database
   * down), kafkajs delivers the whole batch again; chunks that already committed are
   * recognised as duplicates, so nothing is lost and nothing is applied twice.
   */
  private async handle(messages: KafkaMessage[]) {
    const events: LedgerEvent[] = [];
    const spans = [];
    for (const message of messages) {
      const event = this.parse(message);
      if (event) {
        events.push(event);
        // Continue the trace that the outbox relay put into the message headers.
        const traceparent = message.headers?.traceparent?.toString();
        if (traceparent) {
          spans.push(startSpanFrom({ traceparent }, 'projection apply', SpanKind.CONSUMER, {
            'messaging.system': 'kafka',
            'ledger.event_type': event.type,
            'ledger.event_id': event.eventId,
          }));
        }
      } else {
        // A message that can never be parsed must not block the partition forever.
        this.stats.invalid++;
        projectionEventsTotal.inc({ result: 'invalid' });
        this.log.error(`skipping invalid message at offset ${message.offset}`);
      }
    }
    let counts;
    try {
      counts = await this.projection.applyBatch(events);
      endSpans(spans);
    } catch (err) {
      endSpans(spans, err);
      throw err;
    }
    for (const result of ['applied', 'duplicate', 'ignored'] as const) {
      this.stats[result] += counts[result];
      projectionEventsTotal.inc({ result }, counts[result]);
    }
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
      if (isHoldEvent(event.type)) {
        const d = event.data;
        const valid = d && typeof d.from_account_id === 'string' && typeof d.currency === 'string' && /^-?\d+$/.test(String(d.heldDelta));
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

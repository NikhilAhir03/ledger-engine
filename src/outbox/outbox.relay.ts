import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { Partitioners, Producer } from 'kafkajs';
import { DbService } from '../db/db.service';
import { KafkaService } from '../kafka/kafka.service';
import { outboxPublishedTotal } from '../observability/metrics';
import { SpanKind, carrierOf, endSpans, startSpanFrom } from '../observability/trace';

/**
 * Polls the outbox table and publishes events to Kafka (at-least-once delivery).
 *
 * - A row is marked published only after Kafka acknowledged the batch, in the same DB
 *   transaction that selected it. A crash in between re-sends the batch, so consumers
 *   must be idempotent (they dedupe on eventId).
 * - FOR UPDATE SKIP LOCKED lets several relay instances run without publishing the same
 *   row twice at the same time. Ordering is then only guaranteed within one batch, which
 *   is why the projections in this project are order-independent.
 */
const BATCH_SIZE = 500;

@Injectable()
export class OutboxRelay implements OnModuleInit, OnModuleDestroy {
  private readonly log = new Logger(OutboxRelay.name);
  private producer?: Producer;
  private timer?: NodeJS.Timeout;
  private inFlight: Promise<void> = Promise.resolve();
  private running = false;
  private stopped = false;

  constructor(
    private readonly db: DbService,
    private readonly kafka: KafkaService,
  ) {}

  onModuleInit() {
    if (!this.kafka.enabled) {
      this.log.log('outbox relay disabled (KAFKA_ENABLED=false); events stay in the outbox table');
      return;
    }
    void this.kafka.startWithRetry('outbox relay', () => this.start(), () => this.stopped);
  }

  private async start() {
    await this.kafka.ensureTopics();
    const producer = this.kafka.client.producer({
      idempotent: true,
      maxInFlightRequests: 1,
      createPartitioner: Partitioners.DefaultPartitioner,
    });
    await producer.connect();
    this.producer = producer;
    this.timer = setInterval(() => {
      if (!this.running) this.inFlight = this.tick();
    }, Number(process.env.OUTBOX_POLL_MS ?? 500));
  }

  private async tick() {
    this.running = true;
    try {
      // Keep going while full batches come back, so a backlog drains at full speed.
      while (!this.stopped && (await this.publishBatch()) === BATCH_SIZE) {
        /* next batch */
      }
    } catch (err) {
      // Nothing was marked published, so the same rows are retried on the next tick.
      this.log.error(`relay tick failed: ${(err as Error).message}`);
    } finally {
      this.running = false;
    }
  }

  /** Publishes up to BATCH_SIZE events and returns how many it published. */
  private publishBatch(): Promise<number> {
    return this.db.tx(async (c) => {
      const { rows } = await c.query(
        `SELECT id, topic, aggregate_id, event_type, payload, created_at, trace_context FROM outbox
          WHERE published_at IS NULL ORDER BY id LIMIT ${BATCH_SIZE}
          FOR UPDATE SKIP LOCKED`,
      );
      if (rows.length === 0) return 0;

      const byTopic = new Map<string, typeof rows>();
      for (const r of rows) byTopic.set(r.topic, [...(byTopic.get(r.topic) ?? []), r]);

      // One span per event that belongs to a trace; its context travels in the Kafka headers.
      const spans = rows.map((r) =>
        startSpanFrom(r.trace_context, 'outbox publish', SpanKind.PRODUCER, {
          'messaging.system': 'kafka',
          'messaging.destination.name': r.topic,
          'ledger.event_type': r.event_type,
        }),
      );
      const spanOf = new Map(rows.map((r, i) => [r, spans[i]]));
      try {
        await this.producer!.sendBatch({
          topicMessages: [...byTopic].map(([topic, msgs]) => ({
            topic,
            messages: msgs.map((r) => {
              const span = spanOf.get(r);
              return {
                key: r.aggregate_id,
                value: JSON.stringify({ eventId: String(r.id), type: r.event_type, occurredAt: r.created_at, data: r.payload }),
                headers: { 'event-type': r.event_type, ...(span ? carrierOf(span) : {}) },
              };
            }),
          })),
        });
        endSpans(spans);
      } catch (err) {
        endSpans(spans, err);
        throw err;
      }
      await c.query(`UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])`, [rows.map((r) => r.id)]);
      for (const [topic, msgs] of byTopic) outboxPublishedTotal.inc({ topic }, msgs.length);
      return rows.length;
    });
  }

  async onModuleDestroy() {
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    await this.inFlight;
    await this.producer?.disconnect();
  }
}

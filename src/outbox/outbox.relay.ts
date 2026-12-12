import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { Kafka, Producer } from 'kafkajs';
import { DbService } from '../db/db.service';

/**
 * Polls the outbox table and publishes events to Kafka (at-least-once delivery).
 * FOR UPDATE SKIP LOCKED lets you run several relay instances without double-publishing a batch.
 * Consumers must still be idempotent (dedupe on the event id) because a crash between
 * "send" and "commit" will resend a batch.
 */
@Injectable()
export class OutboxRelay implements OnModuleInit, OnModuleDestroy {
  private readonly log = new Logger(OutboxRelay.name);
  private producer?: Producer;
  private timer?: NodeJS.Timeout;
  private running = false;
  private readonly topic = process.env.OUTBOX_TOPIC ?? 'ledger.events';

  constructor(private readonly db: DbService) {}

  async onModuleInit() {
    if (process.env.OUTBOX_RELAY_ENABLED !== 'true') {
      this.log.log('outbox relay disabled (set OUTBOX_RELAY_ENABLED=true)');
      return;
    }
    const kafka = new Kafka({
      clientId: 'ledger-outbox-relay',
      brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
    });
    this.producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
    await this.producer.connect();
    this.timer = setInterval(() => void this.tick(), 500);
    this.log.log(`outbox relay publishing to "${this.topic}"`);
  }

  private async tick() {
    if (this.running || !this.producer) return;
    this.running = true;
    try {
      const published = await this.db.tx(async (c) => {
        const { rows } = await c.query(
          `SELECT id, topic, aggregate_id, event_type, payload, created_at FROM outbox
            WHERE published_at IS NULL ORDER BY id LIMIT 100
            FOR UPDATE SKIP LOCKED`,
        );
        if (rows.length === 0) return 0;
        // Group by topic (normal events vs dead-letter) and send in one batch.
        const byTopic = new Map<string, typeof rows>();
        for (const r of rows) {
          const topic = r.topic === 'ledger.events' ? this.topic : r.topic;
          byTopic.set(topic, [...(byTopic.get(topic) ?? []), r]);
        }
        await this.producer!.sendBatch({
          topicMessages: [...byTopic].map(([topic, msgs]) => ({
            topic,
            messages: msgs.map((r) => ({
              key: r.aggregate_id, // same key -> same partition -> ordered per aggregate
              value: JSON.stringify({ eventId: String(r.id), type: r.event_type, occurredAt: r.created_at, data: r.payload }),
              headers: { 'event-type': r.event_type },
            })),
          })),
        });
        await c.query(`UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])`, [rows.map((r) => r.id)]);
        return rows.length;
      });
      if (published) this.log.debug(`published ${published} events`);
    } catch (err) {
      this.log.error(`relay tick failed: ${(err as Error).message}`);
    } finally {
      this.running = false;
    }
  }

  async onModuleDestroy() {
    if (this.timer) clearInterval(this.timer);
    await this.producer?.disconnect();
  }
}

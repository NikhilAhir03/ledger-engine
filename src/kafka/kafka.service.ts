import { Injectable, Logger } from '@nestjs/common';
import { Kafka, logLevel } from 'kafkajs';

export const EVENTS_TOPIC = 'ledger.events';
export const DLQ_TOPIC = 'ledger.payouts.dlq';

/**
 * Shared Kafka client. Kafka is never required for the API to boot or to accept writes:
 * events wait in the outbox table until the broker is reachable.
 */
@Injectable()
export class KafkaService {
  private readonly log = new Logger(KafkaService.name);
  readonly enabled = process.env.KAFKA_ENABLED !== 'false';
  readonly client = new Kafka({
    clientId: 'ledger-engine',
    brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
    logLevel: logLevel.ERROR,
  });
  /** How long the group waits for a dead consumer before giving its partitions to another one. */
  readonly sessionTimeoutMs = Number(process.env.KAFKA_SESSION_TIMEOUT_MS ?? 30_000);
  private topicsReady?: Promise<void>;

  /** Creates the topics once (no-op if they already exist). */
  ensureTopics(): Promise<void> {
    this.topicsReady ??= this.createTopics().catch((err) => {
      this.topicsReady = undefined; // allow the next caller to retry
      throw err;
    });
    return this.topicsReady;
  }

  private async createTopics() {
    const replicationFactor = Number(process.env.KAFKA_REPLICATION_FACTOR ?? 1);
    const admin = this.client.admin();
    await admin.connect();
    try {
      await admin.createTopics({
        waitForLeaders: true,
        topics: [
          { topic: EVENTS_TOPIC, numPartitions: 3, replicationFactor },
          { topic: DLQ_TOPIC, numPartitions: 1, replicationFactor },
        ],
      });
    } finally {
      await admin.disconnect();
    }
  }

  /** Runs `start` in the background, retrying every 3s until it succeeds or `isStopped()` is true. */
  async startWithRetry(name: string, start: () => Promise<void>, isStopped: () => boolean) {
    while (!isStopped()) {
      try {
        await start();
        this.log.log(`${name} started`);
        return;
      } catch (err) {
        this.log.warn(`${name}: Kafka not ready (${(err as Error).message}); retrying in 3s`);
        await new Promise((r) => setTimeout(r, 3000));
      }
    }
  }
}

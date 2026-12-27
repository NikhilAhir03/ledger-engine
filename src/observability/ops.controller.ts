import { Controller, Get, Header, OnApplicationShutdown, ServiceUnavailableException } from '@nestjs/common';
import { register } from 'prom-client';
import { DbService } from '../db/db.service';
import { shutdownTracing } from '../tracing';
import { holdsActive, outboxOldestAge, outboxUnpublished, payoutsInFlight, pgPoolConnections } from './metrics';

@Controller()
export class OpsController implements OnApplicationShutdown {
  constructor(private readonly db: DbService) {}

  /** Send the spans that are still buffered before the process exits. */
  onApplicationShutdown() {
    return shutdownTracing();
  }

  /** Liveness: the process is up. */
  @Get('health/live')
  live() {
    return { status: 'ok' };
  }

  /** Readiness: the database answers. Kafka is deliberately not part of readiness (the outbox buffers events). */
  @Get('health/ready')
  async ready() {
    try {
      await this.db.query('SELECT 1');
      return { status: 'ok' };
    } catch (err) {
      throw new ServiceUnavailableException(`database unavailable: ${(err as Error).message}`);
    }
  }

  /** Prometheus scrape endpoint. */
  @Get('metrics')
  @Header('Content-Type', register.contentType)
  async metrics() {
    const { pool } = this.db;
    pgPoolConnections.set({ state: 'total' }, pool.totalCount);
    pgPoolConnections.set({ state: 'idle' }, pool.idleCount);
    pgPoolConnections.set({ state: 'waiting' }, pool.waitingCount);
    try {
      const { rows: [r] } = await this.db.query(
        `SELECT (SELECT count(*) FROM outbox WHERE published_at IS NULL)::int AS unpublished,
                COALESCE((SELECT EXTRACT(EPOCH FROM now() - min(created_at)) FROM outbox WHERE published_at IS NULL), 0)::float AS oldest_age,
                (SELECT count(*) FROM payouts WHERE status = 'RESERVED')::int AS in_flight,
                (SELECT count(*) FROM holds WHERE status = 'ACTIVE')::int AS holds_active`,
      );
      outboxUnpublished.set(r.unpublished);
      outboxOldestAge.set(r.oldest_age);
      payoutsInFlight.set(r.in_flight);
      holdsActive.set(r.holds_active);
    } catch {
      // Database down: still serve the process metrics; /health/ready reports the outage.
    }
    return register.metrics();
  }
}

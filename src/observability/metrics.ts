import { IncomingMessage, ServerResponse } from 'http';
import { Counter, Gauge, Histogram, collectDefaultMetrics } from 'prom-client';

collectDefaultMetrics(); // process CPU, memory, event-loop lag, GC

export const httpDuration = new Histogram({
  name: 'http_request_duration_seconds',
  help: 'HTTP request duration by route and status',
  labelNames: ['method', 'route', 'status'],
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
});

export const transfersTotal = new Counter({
  name: 'ledger_transfers_total',
  help: 'Committed transfer requests; "replayed" means answered from the idempotency store',
  labelNames: ['result'],
});

export const fxTransfersTotal = new Counter({
  name: 'ledger_fx_transfers_total',
  help: 'Committed currency conversions',
  labelNames: ['pair', 'result'],
});

export const fxFeedFailuresTotal = new Counter({
  name: 'fx_feed_failures_total',
  help: 'Failed fetches from the exchange-rate feed',
});
export const fxFeedLastSuccess = new Gauge({
  name: 'fx_feed_last_success_timestamp_seconds',
  help: 'When the exchange-rate feed was last refreshed completely',
});

export const holdsTotal = new Counter({
  name: 'holds_total',
  help: 'Committed changes of payment holds; replayed requests are not counted',
  labelNames: ['action'],
});

export const payoutsCreatedTotal = new Counter({
  name: 'payouts_created_total',
  help: 'Accepted payout requests',
  labelNames: ['result'],
});

export const bankCallsTotal = new Counter({
  name: 'payout_bank_calls_total',
  help: 'Calls to the bank by outcome',
  labelNames: ['outcome'],
});

export const payoutsFinalizedTotal = new Counter({
  name: 'payouts_finalized_total',
  help: 'Payouts that reached a final state',
  labelNames: ['status'],
});

export const outboxPublishedTotal = new Counter({
  name: 'outbox_published_events_total',
  help: 'Events published to Kafka',
  labelNames: ['topic'],
});

export const projectionEventsTotal = new Counter({
  name: 'projection_events_total',
  help: 'Events handled by the read-model consumer',
  labelNames: ['result'],
});

// Set from the database on every scrape (see MetricsController).
export const outboxUnpublished = new Gauge({
  name: 'outbox_unpublished_events',
  help: 'Events waiting in the outbox; grows while Kafka is unreachable',
});
export const outboxOldestAge = new Gauge({
  name: 'outbox_oldest_unpublished_age_seconds',
  help: 'Age of the oldest unpublished outbox event',
});
export const payoutsInFlight = new Gauge({
  name: 'payouts_in_flight',
  help: 'Payouts reserved but not yet settled or reversed',
});
export const holdsActive = new Gauge({
  name: 'holds_active',
  help: 'Holds that are neither captured, released nor expired',
});
export const pgPoolConnections = new Gauge({
  name: 'pg_pool_connections',
  help: 'PostgreSQL pool connections by state',
  labelNames: ['state'],
});

/** Records every request. Uses the matched route pattern, never the raw URL, to keep label cardinality low. */
export function httpMetrics(req: IncomingMessage & { route?: { path?: string } }, res: ServerResponse, next: () => void) {
  const stop = httpDuration.startTimer();
  res.on('finish', () => {
    stop({ method: req.method ?? 'UNKNOWN', route: req.route?.path ?? 'unmatched', status: String(res.statusCode) });
  });
  next();
}

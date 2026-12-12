-- Distributed tracing: the W3C trace context (traceparent) of the request that caused an event
-- or a payout is stored with it, so the trace continues across the asynchronous hops
-- (outbox -> Kafka -> consumer, and API -> payout worker). NULL when tracing is off.
ALTER TABLE outbox  ADD COLUMN trace_context JSONB;
ALTER TABLE payouts ADD COLUMN trace_context JSONB;

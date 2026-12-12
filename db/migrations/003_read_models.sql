-- Week 5: read side (CQRS). These tables are built ONLY from Kafka events, never written
-- by the transfer/payout code paths. In production they would usually live in a separate database.

-- Consumer-side dedupe: an event id is recorded in the same transaction as its effects,
-- so redelivered events (at-least-once) are applied exactly once.
CREATE TABLE processed_events (
  consumer     TEXT        NOT NULL,
  event_id     BIGINT      NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

CREATE TABLE rm_account_balances (
  account_id     UUID PRIMARY KEY,
  currency       CHAR(3)     NOT NULL,
  balance        BIGINT      NOT NULL DEFAULT 0,
  credits_total  BIGINT      NOT NULL DEFAULT 0,
  debits_total   BIGINT      NOT NULL DEFAULT 0,
  entry_count    INT         NOT NULL DEFAULT 0,
  last_posted_at TIMESTAMPTZ,
  updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE rm_account_daily (
  account_id  UUID   NOT NULL,
  day         DATE   NOT NULL,  -- UTC day of the posting
  credits     BIGINT NOT NULL DEFAULT 0,
  debits      BIGINT NOT NULL DEFAULT 0,
  entry_count INT    NOT NULL DEFAULT 0,
  PRIMARY KEY (account_id, day)
);

-- From now on every posting emits one `ledger.posted` event. Backfill that event for
-- postings made before this migration, so the read model covers the full history.
INSERT INTO outbox (aggregate_type, aggregate_id, event_type, payload)
SELECT 'transaction', t.id::text, 'ledger.posted',
       jsonb_build_object(
         'transactionId', t.id,
         'fromAccountId', d.account_id,
         'toAccountId',   c.account_id,
         'amount',        c.amount::text,
         'currency',      a.currency,
         'reference',     t.reference,
         'createdAt',     to_char(t.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'))
  FROM transactions t
  JOIN entries d ON d.transaction_id = t.id AND d.amount < 0
  JOIN entries c ON c.transaction_id = t.id AND c.amount > 0
  JOIN accounts a ON a.id = c.account_id
 ORDER BY t.created_at, t.id;

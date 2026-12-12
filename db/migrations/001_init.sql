-- Double-entry ledger schema.
-- Money is stored as BIGINT minor units (paise/cents). Never use floats for money.

CREATE TABLE accounts (
  id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  name           TEXT        NOT NULL,
  currency       CHAR(3)     NOT NULL,
  balance        BIGINT      NOT NULL DEFAULT 0,
  allow_negative BOOLEAN     NOT NULL DEFAULT FALSE,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  -- Last line of defence: the database itself refuses an overdraft.
  CONSTRAINT no_overdraft CHECK (allow_negative OR balance >= 0)
);

CREATE TABLE transactions (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  idempotency_key TEXT        NOT NULL UNIQUE,
  reference       TEXT,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE entries (
  id             BIGSERIAL PRIMARY KEY,
  transaction_id UUID        NOT NULL REFERENCES transactions(id),
  account_id     UUID        NOT NULL REFERENCES accounts(id),
  amount         BIGINT      NOT NULL CHECK (amount <> 0), -- negative = debit, positive = credit
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX entries_account_idx ON entries(account_id, id);

-- Invariant: entries of every transaction sum to zero.
-- Checked at COMMIT (deferred), so a transaction can insert its legs one by one.
CREATE FUNCTION check_transaction_balanced() RETURNS trigger AS $$
BEGIN
  IF (SELECT COALESCE(SUM(amount), 0) FROM entries WHERE transaction_id = NEW.transaction_id) <> 0 THEN
    RAISE EXCEPTION 'transaction % is not balanced', NEW.transaction_id;
  END IF;
  RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE CONSTRAINT TRIGGER entries_balanced
  AFTER INSERT ON entries
  DEFERRABLE INITIALLY DEFERRED
  FOR EACH ROW EXECUTE FUNCTION check_transaction_balanced();

-- Stored responses so a retried request returns the same result instead of paying twice.
CREATE TABLE idempotency_keys (
  key          TEXT PRIMARY KEY,
  request_hash TEXT        NOT NULL,
  response     JSONB,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Transactional outbox: events are written in the SAME db transaction as the money movement,
-- then a relay publishes them to Kafka. No lost events, no dual-write problem.
CREATE TABLE outbox (
  id             BIGSERIAL PRIMARY KEY,
  aggregate_type TEXT        NOT NULL,
  aggregate_id   TEXT        NOT NULL,
  event_type     TEXT        NOT NULL,
  payload        JSONB       NOT NULL,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at   TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished_idx ON outbox(id) WHERE published_at IS NULL;

-- "World" account: the outside world (bank, card network). It may go negative,
-- so deposits are just transfers from world -> user.
INSERT INTO accounts (id, name, currency, allow_negative)
VALUES ('00000000-0000-4000-8000-000000000001', 'world:INR', 'INR', TRUE);

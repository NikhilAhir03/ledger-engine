-- Week 4: payout saga.
--   1. RESERVE : user -> payouts-clearing   (same DB tx as the payout row)
--   2. SEND    : call the bank (outside any DB tx, protected by a lease)
--   3a. SETTLE : payouts-clearing -> world   (bank confirmed)
--   3b. REVERSE: payouts-clearing -> user    (bank rejected, or retries exhausted) = compensation

-- Clearing (suspense) account that holds reserved money while the bank call is in flight.
-- Its balance must return to 0 once every payout is settled or reversed.
INSERT INTO accounts (id, name, currency, allow_negative)
VALUES ('00000000-0000-4000-8000-000000000002', 'payouts-clearing:INR', 'INR', FALSE);

CREATE TABLE payouts (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  idempotency_key TEXT        NOT NULL UNIQUE,
  account_id      UUID        NOT NULL REFERENCES accounts(id),
  amount          BIGINT      NOT NULL CHECK (amount > 0),
  currency        CHAR(3)     NOT NULL,
  destination     TEXT        NOT NULL,           -- e.g. a UPI id or bank account reference
  status          TEXT        NOT NULL CHECK (status IN ('RESERVED', 'SETTLED', 'REVERSED')),
  attempts        INT         NOT NULL DEFAULT 0,
  next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  locked_until    TIMESTAMPTZ,                    -- lease: which worker is calling the bank right now
  bank_reference  TEXT,
  failure_reason  TEXT,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX payouts_due_idx ON payouts(next_attempt_at) WHERE status = 'RESERVED';

-- Outbox events can now target different topics (normal events vs dead-letter).
ALTER TABLE outbox ADD COLUMN topic TEXT NOT NULL DEFAULT 'ledger.events';

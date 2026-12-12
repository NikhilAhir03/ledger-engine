-- State of the simulated bank. It stands in for an external system, so it must survive
-- an API crash exactly like a real bank would. Nothing in the ledger code reads these tables;
-- only FakeBankClient and the tests do.
CREATE TABLE fake_bank_payments (
  payout_id      UUID PRIMARY KEY,          -- the idempotency key the bank deduplicates on
  amount         BIGINT      NOT NULL,
  currency       CHAR(3)     NOT NULL,
  destination    TEXT        NOT NULL,
  bank_reference TEXT        NOT NULL,
  paid_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE fake_bank_calls (
  payout_id UUID PRIMARY KEY,
  calls     INT NOT NULL
);

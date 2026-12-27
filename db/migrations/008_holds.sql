-- Holds (authorizations): reserve money on the payer's account now, move it later.
--
--   balance    what the ledger says; the sum of the account's entries
--   held       the open part of its ACTIVE holds
--   available  balance - held; the only part that may be spent
--
-- A hold is a promise, not an accounting fact, so it writes no ledger entries. Only a capture
-- moves money. That is the difference to a payout, whose reservation is a real posting to the
-- payouts-clearing account.

ALTER TABLE accounts ADD COLUMN held BIGINT NOT NULL DEFAULT 0;

-- The last line of defence now also protects held money. It matters during a rolling deploy:
-- an old replica only compares the balance, and this constraint is what stops it.
ALTER TABLE accounts DROP CONSTRAINT no_overdraft;
ALTER TABLE accounts
  ADD CONSTRAINT held_not_negative CHECK (held >= 0),
  ADD CONSTRAINT no_overdraft CHECK (allow_negative OR balance - held >= 0);

CREATE TABLE holds (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  idempotency_key TEXT        NOT NULL UNIQUE,
  from_account_id UUID        NOT NULL REFERENCES accounts(id), -- payer
  to_account_id   UUID        NOT NULL REFERENCES accounts(id), -- payee: the only one who may capture or release
  amount          BIGINT      NOT NULL CHECK (amount > 0),
  captured_amount BIGINT      NOT NULL DEFAULT 0 CHECK (captured_amount BETWEEN 0 AND amount),
  currency        CHAR(3)     NOT NULL,
  reference       TEXT,
  status          TEXT        NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'CAPTURED', 'RELEASED', 'EXPIRED')),
  expires_at      TIMESTAMPTZ NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  CHECK (from_account_id <> to_account_id)
);
CREATE INDEX holds_due_idx ON holds(expires_at) WHERE status = 'ACTIVE';

-- Read side: fed by the hold.* events, like the balance is fed by ledger.posted.
ALTER TABLE rm_account_balances ADD COLUMN held BIGINT NOT NULL DEFAULT 0;

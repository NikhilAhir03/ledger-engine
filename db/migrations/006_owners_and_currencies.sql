-- Per-client permissions: an account belongs to the API client that created it.
-- NULL = no owner (system accounts and accounts created with an admin key).
ALTER TABLE accounts ADD COLUMN owner TEXT;
CREATE INDEX accounts_owner_idx ON accounts(owner);

-- System accounts exist once per currency and are found by code, e.g. 'world:USD',
-- 'payouts-clearing:USD', 'fx:USD'. They are created on first use.
ALTER TABLE accounts ADD COLUMN system_code TEXT UNIQUE;
UPDATE accounts SET system_code = 'world:INR'            WHERE id = '00000000-0000-4000-8000-000000000001';
UPDATE accounts SET system_code = 'payouts-clearing:INR' WHERE id = '00000000-0000-4000-8000-000000000002';

-- Exchange rates between major units (1 base = rate quote), e.g. INR/USD = 0.012.
CREATE TABLE fx_rates (
  base       CHAR(3)        NOT NULL,
  quote      CHAR(3)        NOT NULL,
  rate       NUMERIC(24,12) NOT NULL CHECK (rate > 0),
  updated_at TIMESTAMPTZ    NOT NULL DEFAULT now(),
  PRIMARY KEY (base, quote),
  CHECK (base <> quote)
);

-- Where a rate came from. 'manual' rates were set by an admin and are never overwritten by
-- the feed; 'feed' rates are refreshed automatically and are refused once they are too old.
ALTER TABLE fx_rates ADD COLUMN source TEXT NOT NULL DEFAULT 'manual' CHECK (source IN ('manual', 'feed'));

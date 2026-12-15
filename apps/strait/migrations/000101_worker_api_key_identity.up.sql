-- The API key that owns the live stream of this worker. It survives reconnects of the same key and
-- refuses a different key while the row is live, so a guessed worker ID cannot take over across
-- gateways. Rows from before this migration are filled on the liveness flush.
ALTER TABLE workers ADD COLUMN api_key_id uuid;

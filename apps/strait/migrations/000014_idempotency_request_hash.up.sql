-- The keyed hash of the request that claimed an Idempotency-Key, so another
-- request that reuses the key is refused. Claims with no request body to
-- compare, such as a signature replay guard, leave it null.
ALTER TABLE idempotency_keys ADD COLUMN request_hash text;

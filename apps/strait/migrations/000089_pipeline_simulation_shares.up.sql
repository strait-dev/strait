-- A saved simulation knows the version it played, and can be shared for a while. The
-- token of a share is shown once: only its hash is kept.
ALTER TABLE pipeline_simulations
    ADD COLUMN pipeline_version integer,
    ADD COLUMN share_token_hash text,
    ADD COLUMN share_expires_at timestamptz;

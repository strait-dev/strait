-- retrying_since is when the first failed attempt of a run started. The limit of a retry policy on
-- the time spent retrying counts from it. declared_error is the typed error that ended the last
-- attempt, when the customer's code declared one.
ALTER TABLE runs
    ADD COLUMN retrying_since timestamptz,
    ADD COLUMN declared_error jsonb;

-- The shape of an event's payload. Receivers get it as "version". A writer of a new shape sets it, and every
-- writer there is keeps the default. The constant default rewrites no row: the column reaches each day partition
-- that exists, and a partition made later copies it from the parent.
ALTER TABLE event_outbox ADD COLUMN version integer DEFAULT 1 NOT NULL;

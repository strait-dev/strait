-- Every completion of a project adds its cost to the same usage_daily row, so completions of one
-- project waited on one row lock for the length of their transactions. A row now belongs to a
-- shard, and a writer adds to the shard its connection owns: writers on different connections
-- do not wait for each other. A total is the sum of the rows of a project, day and meter, which
-- is how every read of the table already adds it up. Rows that exist stay in shard 0.
-- safety-ok: usage_daily belongs to the unreleased v2 line; the new column has a constant default, and the binary that ships this migration is the only writer of the key
ALTER TABLE usage_daily ADD COLUMN shard smallint DEFAULT 0 NOT NULL CONSTRAINT usage_daily_shard_check CHECK (shard >= 0 AND shard < 16);
-- safety-ok: same table and reason: the key gains the shard column, and no released process writes it
ALTER TABLE usage_daily DROP CONSTRAINT usage_daily_pkey;
ALTER TABLE usage_daily ADD CONSTRAINT usage_daily_pkey PRIMARY KEY (project_id, day, meter, shard);

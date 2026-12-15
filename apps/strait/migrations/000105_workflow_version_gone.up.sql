-- What the end of a call keeps about an endpoint that answered version_gone. Only a call that ends with
-- version_gone writes them, under the lock of its run, so no other path pays for them and no index names them.
-- versions_gone counts those answers in a row, so the wait before the next call doubles; a move to the named
-- version sets it back. version_held marks a run that the hold policy paused, so a registration of its
-- version can let it go on.
-- One statement for each column: a constant default rewrites no row.
ALTER TABLE run_attempts ADD COLUMN versions_gone integer DEFAULT 0 NOT NULL;
ALTER TABLE run_attempts ADD COLUMN version_held boolean DEFAULT false NOT NULL;

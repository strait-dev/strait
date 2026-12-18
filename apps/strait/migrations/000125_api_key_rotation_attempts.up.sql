-- How many automatic rotations of a key were started and not finished. Each one puts next_rotation_at
-- further off, so keys that cannot rotate leave the turns to the others.
ALTER TABLE api_keys ADD COLUMN rotation_attempts integer DEFAULT 0 NOT NULL;

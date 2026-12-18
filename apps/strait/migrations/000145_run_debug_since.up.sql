-- When debug mode was last turned on for a run that already existed. NULL means that this never happened, so the mode
-- the run was created with holds for all of it, or for all of it until the mode was turned off.
ALTER TABLE runs ADD COLUMN debug_since timestamp with time zone;

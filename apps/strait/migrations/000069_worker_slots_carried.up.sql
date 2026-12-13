-- How many slots of a worker hold calls that came over an earlier stream and that no open task accounts
-- for. Its gateway gives it nothing for those slots, so an engine must not count them as free. A column
-- with a constant default is added without a rewrite of the table.
ALTER TABLE workers ADD COLUMN slots_carried integer DEFAULT 0 NOT NULL;

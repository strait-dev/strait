-- Which registration of the worker wrote the row, or NULL once that one's stream has ended. The end of a
-- stream and the liveness flush compare it, because gateway_id is the same for two streams of one gateway
-- and empty for every all process. A nullable column is added without a rewrite of the table.
ALTER TABLE workers ADD COLUMN registration_id uuid;

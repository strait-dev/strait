-- The trace of a trigger that waits, so that the run it becomes continues it: the W3C traceparent of the request.
ALTER TABLE debounce_pending ADD COLUMN traceparent text;
ALTER TABLE batch_buffer ADD COLUMN traceparent text;

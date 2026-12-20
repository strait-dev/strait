-- A dedupe key names one event for every sender of a project, and a sender bound to one environment does not reach every
-- target of it. senders says what was left for another sender and which waits each one decided. NULL is an event whose
-- sender reached everything.
--
-- An event that a later sender stores for the waits leaves out the environments whose waits an earlier one decided.
-- send_key is the dedupe key of the send an event of a wait belongs to, which the pages of a send by prefix share.
ALTER TABLE events
    ADD COLUMN senders jsonb,
    ADD COLUMN except_environment_ids uuid[],
    ADD COLUMN send_key text;

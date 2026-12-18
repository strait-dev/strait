-- 900701 added the checks NOT VALID, so that they read no row while they held the lock that stops every statement on
-- the table. Validating lets rows be read and written as always.
ALTER TABLE webhook_deliveries VALIDATE CONSTRAINT webhook_deliveries_waiting_for_check;
ALTER TABLE webhook_deliveries VALIDATE CONSTRAINT webhook_deliveries_status_check;

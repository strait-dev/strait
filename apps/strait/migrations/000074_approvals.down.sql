-- Reverses 900100_approvals.up.sql. The timers of these approvals go with them: no code of the older
-- version knows their kinds.
DELETE FROM timers WHERE kind IN ('approval_expiry', 'approval_escalation');
DROP TABLE IF EXISTS approval_decisions;
DROP TABLE IF EXISTS approvals;
DROP TABLE IF EXISTS approval_routes;
DROP TABLE IF EXISTS approval_settings;

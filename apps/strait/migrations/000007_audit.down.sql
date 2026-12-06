-- Reverses 000007_audit.up.sql.
DROP TABLE IF EXISTS
    audit_signing_keys,
    audit_events_deadletter,
    audit_events,
    audit_chain_checkpoints;

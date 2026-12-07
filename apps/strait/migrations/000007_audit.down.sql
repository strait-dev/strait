-- Reverses 000007_audit.up.sql.
DROP FUNCTION IF EXISTS record_restrict_role(name);
DROP FUNCTION IF EXISTS record_trim(uuid, bigint);
DROP TABLE IF EXISTS
    audit_signing_keys,
    audit_events_deadletter,
    record_legal_holds,
    record_checkpoints,
    record_heads,
    record_entries;

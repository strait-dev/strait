-- Reverses 000007_audit.up.sql.
DROP FUNCTION IF EXISTS record_restrict_role(name);
DROP FUNCTION IF EXISTS record_trim(uuid, bigint);
DROP FUNCTION IF EXISTS record_purge_project(uuid, bigint);
DROP TRIGGER IF EXISTS project_tombstone ON projects;
DROP FUNCTION IF EXISTS project_tombstone();
DROP TABLE IF EXISTS
    project_tombstones,
    audit_signing_keys,
    audit_events_deadletter,
    record_legal_holds,
    record_checkpoints,
    record_heads,
    record_entries;

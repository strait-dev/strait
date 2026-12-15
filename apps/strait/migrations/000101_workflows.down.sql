DELETE FROM trigger_keys WHERE scope_kind = 'workflow';
ALTER TABLE trigger_keys DROP CONSTRAINT trigger_keys_scope_kind_check;
ALTER TABLE trigger_keys ADD CONSTRAINT trigger_keys_scope_kind_check CHECK (scope_kind IN ('job', 'pipeline'));

ALTER TABLE workflows DROP CONSTRAINT workflows_current_version_fkey;
DROP TABLE workflow_versions;
DROP FUNCTION workflow_versions_keep_definition();
DROP TABLE workflow_endpoints;
DROP TABLE workflows;

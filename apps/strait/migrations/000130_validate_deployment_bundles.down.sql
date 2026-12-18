ALTER TABLE deployment_versions
    DROP CONSTRAINT deployment_versions_replaced_deployment_id_fkey,
    DROP CONSTRAINT deployment_versions_bundle_direct_check,
    DROP CONSTRAINT deployment_versions_manifest_format_check,
    ADD CONSTRAINT deployment_versions_manifest_format_check CHECK (manifest_format IN ('json', 'bundle')) NOT VALID,
    ADD CONSTRAINT deployment_versions_bundle_direct_check CHECK (manifest_format <> 'bundle' OR strategy = 'direct') NOT VALID,
    ADD CONSTRAINT deployment_versions_replaced_deployment_id_fkey FOREIGN KEY (replaced_deployment_id) REFERENCES deployment_versions (id) ON DELETE SET NULL NOT VALID;

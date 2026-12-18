ALTER TABLE deployment_versions
    DROP CONSTRAINT deployment_versions_replaced_deployment_id_fkey,
    DROP CONSTRAINT deployment_versions_bundle_direct_check,
    DROP CONSTRAINT deployment_versions_manifest_format_check,
    DROP COLUMN replaced_deployment_id,
    DROP COLUMN manifest_checksum,
    DROP COLUMN manifest_format;

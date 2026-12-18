-- 901900 added these NOT VALID, so that they read no row while they held the lock that stops every statement on the
-- table. Validating lets rows be read and written as always.
ALTER TABLE deployment_versions VALIDATE CONSTRAINT deployment_versions_manifest_format_check;
ALTER TABLE deployment_versions VALIDATE CONSTRAINT deployment_versions_bundle_direct_check;
ALTER TABLE deployment_versions VALIDATE CONSTRAINT deployment_versions_replaced_deployment_id_fkey;

-- A deployment says whether its manifest is a bundle, holds the checksum the server made of the manifest, and names
-- the deployment it replaced when it was promoted. Every deployment made before this is a plain document, so no
-- promote of one applies anything.
--
-- safety-ok: a constant default is kept in the catalog and rewrites no row
ALTER TABLE deployment_versions
    ADD COLUMN manifest_format text NOT NULL DEFAULT 'json',
    ADD COLUMN manifest_checksum text NOT NULL DEFAULT '',
    ADD COLUMN replaced_deployment_id uuid;

ALTER TABLE deployment_versions ADD CONSTRAINT deployment_versions_manifest_format_check CHECK (manifest_format IN ('json', 'bundle')) NOT VALID;
-- A bundle is applied to the whole project at once, so there is no part of the traffic to send to it.
ALTER TABLE deployment_versions ADD CONSTRAINT deployment_versions_bundle_direct_check CHECK (manifest_format <> 'bundle' OR strategy = 'direct') NOT VALID;
ALTER TABLE deployment_versions ADD CONSTRAINT deployment_versions_replaced_deployment_id_fkey FOREIGN KEY (replaced_deployment_id) REFERENCES deployment_versions (id) ON DELETE SET NULL NOT VALID;

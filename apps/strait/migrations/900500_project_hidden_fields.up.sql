-- Paths of the fields a project hides in its debug bundles, such as 'customer.email'.
ALTER TABLE project_settings ADD COLUMN hidden_fields text[] DEFAULT '{}' NOT NULL;

ALTER TABLE project_settings
    ADD CONSTRAINT project_settings_hidden_fields_check CHECK (cardinality(hidden_fields) <= 64) NOT VALID;
ALTER TABLE project_settings VALIDATE CONSTRAINT project_settings_hidden_fields_check;

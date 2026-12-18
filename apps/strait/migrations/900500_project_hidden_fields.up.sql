-- Paths of the fields a project hides in its debug bundles, such as 'customer.email'.
-- The check is added NOT VALID and validated by 900501.
ALTER TABLE project_settings ADD COLUMN hidden_fields text[] DEFAULT '{}' NOT NULL;

ALTER TABLE project_settings
    ADD CONSTRAINT project_settings_hidden_fields_check CHECK (cardinality(hidden_fields) <= 64) NOT VALID;

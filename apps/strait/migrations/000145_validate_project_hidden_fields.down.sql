ALTER TABLE project_settings
    DROP CONSTRAINT project_settings_hidden_fields_check,
    ADD CONSTRAINT project_settings_hidden_fields_check CHECK (cardinality(hidden_fields) <= 64) NOT VALID;

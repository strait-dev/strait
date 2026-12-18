ALTER TABLE project_settings
    DROP CONSTRAINT project_settings_hidden_fields_check,
    DROP COLUMN hidden_fields;

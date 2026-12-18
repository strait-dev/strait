ALTER TABLE tag_policies DROP CONSTRAINT tag_policies_project_id_resource_type_user_id_tag_key_tag_v_key;

ALTER TABLE tag_policies
    ADD CONSTRAINT tag_policies_project_id_resource_type_user_id_tag_key_tag_v_key
    UNIQUE (project_id, resource_type, user_id, tag_key, tag_value);

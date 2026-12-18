-- A tag policy without a value is one policy of its user and key, as one with a value is, so granting
-- it again replaces its actions. Of the rows an earlier release stored for it, the newest is what was
-- asked for last, and it stays.

-- The migration role may be subject to row level security, so it asks for every project's rows.
SELECT set_config('app.platform_scope', 'on', true);

-- The table is locked from here to the end, so no second row appears before the new key exists.
ALTER TABLE tag_policies DROP CONSTRAINT tag_policies_project_id_resource_type_user_id_tag_key_tag_v_key;

DELETE FROM tag_policies older
USING tag_policies newer
WHERE older.tag_value IS NULL AND newer.tag_value IS NULL
  AND newer.project_id = older.project_id
  AND newer.resource_type = older.resource_type
  AND newer.user_id = older.user_id
  AND newer.tag_key = older.tag_key
  AND (newer.created_at, newer.id) > (older.created_at, older.id);

-- safety-ok: tag_policies holds a few rows for each member of a project, so the index is built at once.
ALTER TABLE tag_policies
    ADD CONSTRAINT tag_policies_project_id_resource_type_user_id_tag_key_tag_v_key
    UNIQUE NULLS NOT DISTINCT (project_id, resource_type, user_id, tag_key, tag_value);

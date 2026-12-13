-- The replacement an automatic rotation has stored and not finished yet. It works, because its webhook
-- may try it, but the rotation counts only once replaced_by_key_id is set. The next try of the rotation
-- reads it here and revokes it.
ALTER TABLE api_keys ADD COLUMN pending_replacement_id uuid;

ALTER TABLE org_former_members DROP COLUMN IF EXISTS read_at;
ALTER TABLE org_members DROP COLUMN IF EXISTS read_at;
ALTER TABLE organizations DROP COLUMN IF EXISTS members_list_read_at;
ALTER TABLE organizations DROP COLUMN IF EXISTS members_read_at;

-- When the sign-in service read the members that were last applied, by its own clock. An older read is refused, so
-- calls that arrive late or twice change nothing. NULL is a change that was applied before its time was kept.
ALTER TABLE organizations ADD COLUMN IF NOT EXISTS members_read_at timestamptz;
ALTER TABLE organizations ADD COLUMN IF NOT EXISTS members_list_read_at timestamptz;
ALTER TABLE org_members ADD COLUMN IF NOT EXISTS read_at timestamptz;
ALTER TABLE org_former_members ADD COLUMN IF NOT EXISTS read_at timestamptz;

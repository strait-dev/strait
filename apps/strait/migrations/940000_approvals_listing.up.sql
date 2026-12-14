-- The approvals of a project in every state, newest first. The inbox has an index of its own, which
-- holds only the approvals that wait.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_approvals_project ON approvals (project_id, id DESC);

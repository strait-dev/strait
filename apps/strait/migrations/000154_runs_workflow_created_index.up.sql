-- The workflow runs of a project, newest first. The index of every run of the project holds its job runs too, which can
-- be many times more, so a page of workflow runs would read past them.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_runs_workflow_created
    ON runs (project_id, created_at DESC) WHERE kind = 'workflow';

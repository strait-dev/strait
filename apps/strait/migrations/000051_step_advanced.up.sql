-- A finished step counts toward its dependents once, in the statement that records it: advanced
-- says it has. The count lives in each dependent's deps_completed, so a step becomes ready
-- without listing the run's steps.
ALTER TABLE workflow_step_runs ADD COLUMN advanced boolean DEFAULT false NOT NULL;

UPDATE workflow_step_runs SET advanced = true
WHERE status IN ('completed', 'failed', 'skipped', 'canceled');

-- Steps finished before this migration counted toward their dependents through a queue that may
-- not have been drained, so the counts are taken again from the step statuses.
UPDATE workflow_step_runs s
SET deps_completed = LEAST(s.deps_required, c.n)
FROM (
    SELECT w.id, count(*)::integer AS n
    FROM workflow_step_runs w
    JOIN workflow_runs r ON r.id = w.workflow_run_id
    JOIN workflow_version_steps v
      ON v.workflow_version_id = r.workflow_id || ':v' || r.workflow_version AND v.step_ref = w.step_ref
    JOIN workflow_step_runs d
      ON d.workflow_run_id = w.workflow_run_id AND d.step_ref = ANY (v.depends_on)
     AND d.status IN ('completed', 'skipped')
    WHERE w.status = 'waiting' AND r.status IN ('pending', 'running', 'paused')
    GROUP BY w.id
) c
WHERE s.id = c.id AND c.n > s.deps_completed;

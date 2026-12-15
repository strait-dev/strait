package store

// runWorkflowWaitEffect is the part of the statement that moves runs that concerns workflow waits:
//
//   - A child an invoke waits for that ends gets a workflow_child timer, which tells its parent in a later
//     transaction (specs/workflowwait, rule 12). Written in the statement that ends the child, it cannot be lost
//     between that end and the telling, and the timer is fired again until it is applied.
//   - A workflow run that ends with open waits gets a workflow_cancel_children timer, which closes its waits and
//     cancels the children of its invokes, each in a transaction of its own, so the cancel reaches every child.
//
// Both read the moves already made, and lock nothing: no transaction locks a parent and its child.
const runWorkflowWaitEffect = `
run_workflow_wait AS (
	INSERT INTO timers (kind, subject_id, project_id, environment_id, fire_at)
	SELECT t.kind, t.subject_id, m.project_id, m.environment_id, now()
	FROM changed m
	CROSS JOIN LATERAL (
		SELECT 'workflow_child' AS kind, m.id::text AS subject_id
		WHERE m.parent_run_id IS NOT NULL
		  AND EXISTS (
			SELECT 1 FROM workflow_run_waits w
			WHERE w.project_id = m.project_id AND w.child_run_id = m.id AND w.state = 'open')
		UNION ALL
		SELECT 'workflow_cancel_children', m.id::text
		WHERE m.kind = 'workflow'
		  AND EXISTS (SELECT 1 FROM workflow_run_waits w WHERE w.run_id = m.id AND w.state = 'open')
	) t
	WHERE m.from_state IN ` + runUnfinishedStates + ` AND m.state NOT IN ` + runUnfinishedStates + `
	ON CONFLICT (kind, subject_id) DO NOTHING
)`

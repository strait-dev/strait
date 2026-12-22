package store

// Counts of queued and of running runs. The indexes of runs name index_state, which reads active for
// both, so a claim writes no index and no index can tell the two apart. A count of one of them by
// state reads every active run from the table, which costs a project its whole backlog.
//
// run_slots tells them apart. A run takes its slot in the statement that makes it running, and
// nothing frees the slot of a run that stays running, so every running run has one. The statement that
// takes a run out of running frees its slot, also one that a claim took while that statement waited
// (runLateClaimEffect). A count does not lean on that: a slot only says which runs to look at, each is
// looked up by id, and its state decides. Queued runs are then the active ones less the running ones.
// Both halves must be read by one statement, so that they come from one snapshot: a run claimed
// between two statements would be counted twice or not at all.

// runIsRunning joins the run r of a slot s. The state is written so that no index can answer it, which
// leaves the planner the primary key.
//
// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
const runIsRunning = " JOIN runs r ON r.id = s.run_id AND (r.state = 'running') IS TRUE"

// RunningRunsSQL is the FROM list of the running runs r of every project, with the slot s of each.
//
// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
const RunningRunsSQL = "run_slots s" + runIsRunning

// projectSlots is the FROM list of the slots s of the projects that project selects, such as "= $1". A slot names
// the definition of its run, so it is found through the definitions of the projects, as the index of run_slots
// leads with the definition: the jobs for job runs, and the workflows for workflow runs, whose slot names their
// workflow. The cost then follows the project, not what every other project runs. The definition of a running run
// always exists: a claim joins it, and a definition with unfinished runs is not deleted.
func projectSlots(project string) string {
	return "(SELECT s.run_id, s.project_id, s.environment_id FROM jobs j JOIN run_slots s ON s.definition_id = j.id" +
		" WHERE j.project_id " + project + " AND s.project_id " + project +
		" UNION ALL SELECT s.run_id, s.project_id, s.environment_id FROM workflows w" +
		" JOIN run_slots s ON s.definition_id = w.id WHERE w.project_id " + project + " AND s.project_id " + project + ") s"
}

// runningRunsOf is the FROM list and WHERE clause of the running runs r of the projects the condition
// project selects, such as "= $1".
func runningRunsOf(project string) string {
	// run-kinds: job, workflow, agent, external. A slot of a job or of a workflow names the run.
	return projectSlots(project) + runIsRunning + " WHERE r.project_id " + project
}

// CountQueuedRunsSQL is a scalar expression that counts the queued runs of the project bound to the
// placeholder project.
func CountQueuedRunsSQL(project string) string {
	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	return "((SELECT count(*) FROM runs a WHERE a.project_id = " + project + " AND a.index_state = 'active')" +
		" - (SELECT count(*) FROM " + runningRunsOf("= "+project) + "))"
}

// countAdmissionRunsSQL counts what the project run quotas are compared with: the runs that have not
// started, queued or scheduled, and the running ones.
//
// run-kinds: job, workflow, agent, external. It finds runs by index_state.
var countAdmissionRunsSQL = `
	SELECT unfinished.runs - running.runs, running.runs
	FROM (SELECT count(*) AS runs FROM runs a
	      WHERE a.project_id = $1 AND a.index_state IN ('active', 'scheduled')) unfinished
	CROSS JOIN (SELECT count(*) AS runs FROM ` + runningRunsOf("= $1") + `) running`

// countAdmissionRunsUpToSQL is countAdmissionRunsSQL that stops at $2 runs that have not started, so an
// admission does not read the backlog of the project. The running runs are counted in full, and as many
// more unfinished ones are read, because they are taken off: the answer is the exact count, or $2 when
// there are as many or more. A comparison with a limit of $2 therefore decides as the exact count does.
//
// run-kinds: job, workflow, agent, external. It finds runs by index_state.
var countAdmissionRunsUpToSQL = `
	WITH running AS MATERIALIZED (SELECT count(*) AS runs FROM ` + runningRunsOf("= $1") + `)
	SELECT unfinished.runs - running.runs, running.runs
	FROM running
	CROSS JOIN (SELECT count(*) AS runs FROM (
	      SELECT 1 FROM runs a
	      WHERE a.project_id = $1 AND a.index_state IN ('active', 'scheduled')
	      LIMIT $2::bigint + (SELECT runs FROM running)) a) unfinished`

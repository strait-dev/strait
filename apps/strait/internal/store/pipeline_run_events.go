package store

import "strings"

// A pipeline run announces itself: the statement that creates, moves or deletes one writes its event,
// so a run and its event commit together and no trigger looks at the runs of other kinds. Every writer
// of a pipeline run adds exactly one pipelineRunEvents for what it changed.

const (
	topicPipelineRunCreated      = "pipeline_run.created"
	topicPipelineRunStateChanged = "pipeline_run.state_changed"
	topicPipelineRunUndoChanged  = "pipeline_run.undo_changed"
	topicPipelineRunDeleted      = "pipeline_run.deleted"
)

// pipelineRunEventColumns is what pipelineRunEvents reads of a row of runs, read as r.
const pipelineRunEventColumns = `r.id, r.project_id, r.environment_id, r.definition_id, r.state, r.undo_state,
	r.failure_reason, r.triggered_by, r.created_at, r.started_at, r.finished_at,
	r.trace_context->>'` + traceparentKey + `' AS trace_parent`

// pipelineRunEndFields are the payload fields that say how a run ended and how its undo stands.
const pipelineRunEndFields = `'undo_state', w.undo_state, 'failure_reason', w.failure_reason, `

// pipelineRunEvents is the statement that writes one event for each pipeline run in rows, an
// expression that returns pipelineRunEventColumns. fields are payload fields beside the ones of every
// event, as SQL that reads the rows as w and ends in a comma.
func pipelineRunEvents(topic, rows, fields string) string {
	return `INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, trace_context, payload)
		SELECT w.project_id, w.environment_id, '` + topic + `', 'pipeline_run', w.id::text, w.trace_parent,
		       jsonb_build_object(` + fields + `
		           'pipeline_run_id', w.id, 'pipeline_id', w.definition_id, 'project_id', w.project_id,
		           'state', w.state, 'triggered_by', w.triggered_by,
		           'created_at', w.created_at, 'started_at', w.started_at, 'finished_at', w.finished_at)
		FROM ` + rows + ` w`
}

// deletePipelineRunsSQL deletes the pipeline runs doomed selects, with their approvals, writes a
// deleted event for each, and returns how many. The steps of a run go with it.
func deletePipelineRunsSQL(doomed string) string {
	return `
WITH doomed AS (` + doomed + `),
gone AS (
	DELETE FROM runs r USING doomed d WHERE r.id = d.id AND r.kind = 'pipeline' RETURNING ` + pipelineRunEventColumns + `
),
event AS (` + pipelineRunEvents(topicPipelineRunDeleted, "gone", "") + `),
` + strings.TrimSuffix(deleteApprovalsOf("gone"), ",\n") + `
SELECT count(*) FROM gone`
}

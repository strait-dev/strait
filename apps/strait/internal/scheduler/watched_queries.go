package scheduler

import (
	"strait/internal/domain"
	"strait/internal/queue"
)

// Default watched queries for the plan drift monitor.
//
// Each entry pairs a human-readable name with the SQL text that the
// monitor will EXPLAIN daily to capture its baseline plan. The SQL
// uses safe dummy values for parameterised positions ($1, $2, ...) so
// EXPLAIN can parse and plan them without side effects.

// DefaultWatchedQueries returns the hot-path queries the plan drift
// monitor should baseline: the claim and the major scheduler maintenance
// queries.
func DefaultWatchedQueries() []WatchedQuery {
	queued := "'" + string(domain.RunStateQueued) + "'"
	return []WatchedQuery{
		{
			Name: "ClaimCandidates",
			// run-kinds: job, workflow, agent, external. It finds runs by index_state.
			SQL: `SELECT r.id FROM runs r
				JOIN jobs j ON j.id = r.definition_id
				WHERE r.state = ` + queued + ` AND r.index_state = 'active'
				  AND j.enabled = true AND NOT j.paused
				ORDER BY r.priority DESC, r.created_at ASC
				LIMIT 10`,
		},
		{
			Name: "StaleRuns",
			// state-ok: the open attempts are read through their own partial index, and each names
			// its run.
			//
			// run-kinds: job, workflow, agent, external. A pipeline run has no attempt.
			SQL: `SELECT r.id FROM runs r
				JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt AND a.outcome IS NULL
				WHERE r.state = 'running' AND a.heartbeat_at < now() - a.lease_duration
				ORDER BY a.heartbeat_at
				LIMIT 1000`,
		},
		{
			Name: "DueRetries",
			// run-kinds: job, workflow, agent, external. It finds runs by index_state.
			SQL: `SELECT id FROM runs
				WHERE state = ` + queued + ` AND index_state = 'active' AND next_retry_at <= now()
				ORDER BY next_retry_at, id
				LIMIT 500`,
		},
		{
			Name: "DueSnoozes",
			// run-kinds: job, workflow, agent, external. It finds runs by index_state.
			SQL: `SELECT id FROM runs
				WHERE state = 'waiting' AND index_state = 'waiting' AND next_retry_at <= now()
				ORDER BY next_retry_at, id
				LIMIT 500`,
		},
		{
			Name: "DLQAgeOutMask",
			// run-kinds: job, workflow, agent, external. It finds runs by index_state.
			SQL: `SELECT id FROM runs
				WHERE state = 'dead_letter' AND index_state = 'dead_letter'
				  AND visible_until IS NULL
				  AND finished_at IS NOT NULL
				  AND finished_at < NOW() - INTERVAL '30 days'
				ORDER BY finished_at ASC
				LIMIT 100`,
		},
		{
			Name: "OldestQueuedAge",
			SQL:  queue.OldestReadyRunSQL,
		},
	}
}

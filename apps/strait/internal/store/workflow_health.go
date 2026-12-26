package store

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
)

// The health of code-first workflow runs, as the reaper samples it for the metrics and alerts of
// operations/workflow-*.mdx. It reads and moves nothing.

// Why a live workflow run counts as stuck. Each is a run that a loop of the server should have moved by now.
const (
	// WorkflowStuckQueued is a run due for a claim that no claim took: no endpoint or worker takes it, or the
	// backlog of its project is that long.
	WorkflowStuckQueued = "queued"
	// WorkflowStuckLease is a running run whose call stopped renewing its lease, and the lease sweep did not end
	// the call.
	WorkflowStuckLease = "lease"
	// WorkflowStuckNoWait is a waiting run with no open wait: nothing can wake it.
	WorkflowStuckNoWait = "no_wait"
	// WorkflowStuckOverdueWait is a waiting run whose sleep or event timeout passed and the timer did not fire.
	WorkflowStuckOverdueWait = "overdue_wait"
)

// WorkflowStuckReasons lists every reason, so a sample can say zero for those it did not find.
func WorkflowStuckReasons() []string {
	return []string{WorkflowStuckQueued, WorkflowStuckLease, WorkflowStuckNoWait, WorkflowStuckOverdueWait}
}

// WorkflowHealth is one sample of the workflow runs of every project.
type WorkflowHealth struct {
	// Stuck counts the stuck runs by reason. A reason with none is absent.
	Stuck map[string]int64
	// Held counts the runs the hold policy paused until their code version comes back.
	Held int64
	// OldestHeld is how long the run held the longest has been paused. Zero with none held.
	OldestHeld time.Duration
	// JournalRows is the planner's count of the rows of the journal, which ANALYZE keeps.
	JournalRows int64
	// JournalBytes is the size of the journal on disk, its indexes and TOAST included.
	JournalBytes int64
}

// workflowStuckSQL counts the live workflow runs that stopped moving for longer than $1. It reads the live runs
// through idx_runs_live and each run's attempt and waits through their primary keys, so its cost follows the
// backlog and not the history.
const workflowStuckSQL = `/* action=reaper */
WITH live AS (
	SELECT r.id, r.state, r.updated_at, r.next_retry_at, r.attempt
	FROM runs r
	WHERE r.index_state IN ('active', 'waiting') AND r.state IN ('queued', 'running', 'waiting') AND r.kind = 'workflow'
),
judged AS (
	SELECT CASE
		WHEN l.state = 'queued' AND GREATEST(l.updated_at, l.next_retry_at) < now() - $1::interval THEN '` + WorkflowStuckQueued + `'
		WHEN l.state = 'running' AND EXISTS (
			SELECT 1 FROM run_attempts a
			WHERE a.run_id = l.id AND a.attempt_number = l.attempt AND a.outcome IS NULL
			  AND a.heartbeat_at < now() - COALESCE(a.lease_duration, interval '0') - $1::interval
		) THEN '` + WorkflowStuckLease + `'
		WHEN l.state = 'waiting' AND l.updated_at < now() - $1::interval AND NOT EXISTS (
			SELECT 1 FROM workflow_run_waits w WHERE w.run_id = l.id AND w.state = 'open'
		) THEN '` + WorkflowStuckNoWait + `'
		WHEN l.state = 'waiting' AND EXISTS (
			SELECT 1 FROM workflow_run_waits w
			WHERE w.run_id = l.id AND w.state = 'open' AND w.due_at < now() - $1::interval
		) THEN '` + WorkflowStuckOverdueWait + `'
	END AS reason
	FROM live l
)
SELECT reason, count(*) FROM judged WHERE reason IS NOT NULL GROUP BY reason`

// workflowHeldSQL counts the runs the hold policy paused, and how long the oldest has waited. A manual resume or a
// registration of the version clears version_held, so a paused run with it set is still held.
const workflowHeldSQL = `/* action=reaper */
SELECT count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(r.updated_at)), 0)::float8
FROM runs r
JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
WHERE r.index_state = 'paused' AND r.state = 'paused' AND r.kind = 'workflow' AND a.version_held`

// workflowJournalSizeSQL sums the partitions of the journal from the catalog: no row of the journal is read.
const workflowJournalSizeSQL = `/* action=reaper */
SELECT COALESCE(sum(GREATEST(c.reltuples, 0)), 0)::bigint, COALESCE(sum(pg_total_relation_size(c.oid)), 0)::bigint
FROM pg_inherits i
JOIN pg_class c ON c.oid = i.inhrelid
WHERE i.inhparent = 'public.workflow_run_steps'::regclass`

// SampleWorkflowHealth reads the health of the workflow runs of every project. A run counts as stuck once it has
// not moved for stuckAfter past the time it should have.
func (q *Queries) SampleWorkflowHealth(ctx context.Context, stuckAfter time.Duration) (WorkflowHealth, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SampleWorkflowHealth")
	defer span.End()
	ctx = PlatformContext(ctx, PlatformScheduler)

	health := WorkflowHealth{Stuck: map[string]int64{}}
	rows, err := q.db.Query(ctx, workflowStuckSQL, stuckAfter)
	if err != nil {
		return WorkflowHealth{}, fmt.Errorf("count stuck workflow runs: %w", err)
	}
	for rows.Next() {
		var (
			reason string
			count  int64
		)
		if err := rows.Scan(&reason, &count); err != nil {
			rows.Close()
			return WorkflowHealth{}, fmt.Errorf("count stuck workflow runs: %w", err)
		}
		health.Stuck[reason] = count
	}
	if err := rows.Err(); err != nil {
		return WorkflowHealth{}, fmt.Errorf("count stuck workflow runs: %w", err)
	}

	var oldest float64
	if err := q.db.QueryRow(ctx, workflowHeldSQL).Scan(&health.Held, &oldest); err != nil {
		return WorkflowHealth{}, fmt.Errorf("count held workflow runs: %w", err)
	}
	health.OldestHeld = time.Duration(oldest * float64(time.Second))

	if err := q.db.QueryRow(ctx, workflowJournalSizeSQL).Scan(&health.JournalRows, &health.JournalBytes); err != nil {
		return WorkflowHealth{}, fmt.Errorf("size the workflow journal: %w", err)
	}
	return health, nil
}

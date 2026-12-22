package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

// ErrWorkerTaskLocked says that another transaction holds one of the tasks of a batch. Nothing was written.
var ErrWorkerTaskLocked = errors.New("a worker task of the batch is locked")

// WorkerAck is a worker's word that it took a task. RunID and TaskID are UUIDs.
type WorkerAck struct {
	WorkerID string
	RunID    string
	// TaskID is empty from a worker that names only the run, and then the newest open task of the run is meant.
	TaskID string
	// Age is how long ago the worker said so.
	Age time.Duration
}

// AcknowledgeWorkerTasks records that workers of a project took the tasks they were assigned. A task that moved on while its
// acknowledgement was on the way (its result arrived, or the dispatch gave up on it) is left as it is. Each
// acknowledgement counts for a task of its own worker only.
//
// The statement waits for no lock: an acknowledgement is worth less than the results that would wait behind
// the locks it already has. It writes nothing and returns ErrWorkerTaskLocked when one of the tasks is locked.
func (q *Queries) AcknowledgeWorkerTasks(ctx context.Context, scope ProjectScope, acks []WorkerAck) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AcknowledgeWorkerTasks")
	defer span.End()
	span.SetAttributes(attribute.Int("batch.size", len(acks)))

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("acknowledge worker tasks: %w", err)
	}
	workerIDs, runIDs := make([]string, len(acks)), make([]string, len(acks))
	taskIDs, ages := make([]*string, len(acks)), make([]int64, len(acks))
	for i := range acks {
		a := &acks[i]
		workerIDs[i], runIDs[i], ages[i] = a.WorkerID, a.RunID, a.Age.Microseconds()
		if a.TaskID != "" {
			taskIDs[i] = &a.TaskID
		}
	}
	_, err = q.db.Exec(ctx, `
WITH acks AS (
	SELECT * FROM unnest($1::text[], $2::uuid[], $3::uuid[], $4::bigint[]) AS a(worker_id, run_id, task_id, age_us)
),
named AS (
	SELECT t.id, a.age_us FROM acks a
	JOIN worker_tasks t ON t.id = a.task_id
	WHERE t.worker_id = a.worker_id AND t.project_id = $5 AND t.run_id = a.run_id AND t.status = 'assigned'
	UNION ALL
	SELECT newest.id, a.age_us FROM acks a
	CROSS JOIN LATERAL (
		SELECT t.id, t.status FROM worker_tasks t
		WHERE t.worker_id = a.worker_id AND t.project_id = $5 AND t.run_id = a.run_id
		  AND t.status IN ('assigned', 'accepted')
		ORDER BY t.assigned_at DESC
		LIMIT 1
	) newest
	WHERE a.task_id IS NULL AND newest.status = 'assigned'
),
target AS MATERIALIZED (
	SELECT l.id, p.age_us
	FROM (SELECT id, max(age_us) AS age_us FROM named GROUP BY id ORDER BY id) p
	CROSS JOIN LATERAL (
		SELECT t.id FROM worker_tasks t WHERE t.id = p.id AND t.status = 'assigned' FOR UPDATE OF t NOWAIT
	) l
)
UPDATE worker_tasks t SET status = 'accepted', accepted_at = now() - target.age_us * interval '1 microsecond'
FROM target
WHERE t.id = target.id`, workerIDs, runIDs, taskIDs, ages, projectID)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == pgLockNotAvailable {
		return ErrWorkerTaskLocked
	}
	if err != nil {
		return fmt.Errorf("acknowledge worker tasks: %w", err)
	}
	return nil
}

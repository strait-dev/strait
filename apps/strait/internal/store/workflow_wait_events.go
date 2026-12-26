package store

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// The match of a stored event against the open workflow waits on its key (specs/workflowwait, rules 5 to 7). The
// insert of an event writes a workflow_event timer with it, which is the mark that its waits were not looked at.
// The match comes after that commit, in blocks of WorkflowEventBlock waits: it waits until no opening on the key is
// under way, reads the open waits, and the caller locks their runs by id and pairs waits and events from the
// oldest of each. The timer is deleted with the last block, and a block that is not the last writes it again
// with the last wait it looked at.

// WorkflowEventBlock is the most open waits one event looks at in one transaction.
const WorkflowEventBlock = 500

// WorkflowEventTimerSubject is the subject of the timer of an event that looked at its waits up to afterWait.
func WorkflowEventTimerSubject(eventID, afterWait string) string {
	if afterWait == "" {
		return eventID
	}
	return eventID + "/" + afterWait
}

// ParseWorkflowEventTimerSubject reads the subject of the timer of an event.
func ParseWorkflowEventTimerSubject(subject string) (eventID, afterWait string) {
	eventID, afterWait, _ = strings.Cut(subject, "/")
	return eventID, afterWait
}

// WorkflowEventWaits are the open waits one event looks at in a block.
type WorkflowEventWaits struct {
	EventID, ProjectID, EventKey string
	RunIDs                       []string
	// LastWait is the last wait of a full block, and empty when the block was the last.
	LastWait string
}

// PassWorkflowEventKeys waits until no transaction that is opening a wait on the keys of the events is still
// running. It takes each key alone and gives it back at once: a rollback to the savepoint frees the locks, so the
// transaction holds no key when it goes on to lock runs (specs/workflowwaitlocks, rule 5).
func (q *Queries) PassWorkflowEventKeys(ctx context.Context, eventIDs []string) error {
	if len(eventIDs) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	batch.Queue("SAVEPOINT workflow_event_keys")
	batch.Queue("SET LOCAL lock_timeout = " + strconv.FormatInt(eventBarrierTimeout.Milliseconds(), 10))
	batch.Queue(`SELECT pg_advisory_xact_lock(k.lock) FROM (
		SELECT DISTINCT `+eventKeyLock("project_id", "event_key")+` AS lock
		FROM events WHERE id = ANY($1::uuid[]) AND event_key IS NOT NULL
		ORDER BY 1) k`, eventIDs)
	batch.Queue("ROLLBACK TO SAVEPOINT workflow_event_keys")
	batch.Queue("RELEASE SAVEPOINT workflow_event_keys")
	err := q.sendBatch(ctx, batch, func(results pgx.BatchResults) error { return drain(results, batch.Len()) })
	if err != nil {
		return fmt.Errorf("pass event keys: %w", err)
	}
	return nil
}

// workflowEventWaitsSQL reads, for each event, the next block of open waits on its key after a wait, with their
// runs. The events are read after the barrier, so every opening that began before is committed.
const workflowEventWaitsSQL = `
SELECT e.id::text, e.project_id::text, e.event_key, w.id::text, w.run_id::text
FROM unnest($1::uuid[], $2::text[]) AS a(event_id, after_wait)
JOIN events e ON e.id = a.event_id AND e.event_key IS NOT NULL AND e.reaches_jobs
CROSS JOIN LATERAL (
	SELECT o.id, o.run_id FROM workflow_run_waits o
	WHERE o.project_id = e.project_id AND o.event_key = e.event_key AND o.state = 'open' AND o.kind = 'event'
	  AND o.id > COALESCE(NULLIF(a.after_wait, '')::uuid, '00000000-0000-0000-0000-000000000000'::uuid)
	ORDER BY o.id
	LIMIT $3
) w
ORDER BY e.id, w.id`

// NextWorkflowEventWaits returns, for each event, the next block of open waits on its key after the wait the
// timer names. An event whose key has no open wait is left out.
func (q *Queries) NextWorkflowEventWaits(ctx context.Context, eventIDs, afterWaits []string) ([]WorkflowEventWaits, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.NextWorkflowEventWaits")
	defer span.End()

	rows, err := q.db.Query(ctx, workflowEventWaitsSQL, eventIDs, afterWaits, WorkflowEventBlock)
	if err != nil {
		return nil, fmt.Errorf("next waits of events: %w", err)
	}
	defer rows.Close()
	var (
		out   []WorkflowEventWaits
		count int
	)
	for rows.Next() {
		var eventID, projectID, key, waitID, runID string
		if err := rows.Scan(&eventID, &projectID, &key, &waitID, &runID); err != nil {
			return nil, fmt.Errorf("next waits of events: %w", err)
		}
		if len(out) == 0 || out[len(out)-1].EventID != eventID {
			out = append(out, WorkflowEventWaits{EventID: eventID, ProjectID: projectID, EventKey: key})
			count = 0
		}
		block := &out[len(out)-1]
		block.RunIDs = append(block.RunIDs, runID)
		count++
		if count == WorkflowEventBlock {
			block.LastWait = waitID
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("next waits of events: %w", err)
	}
	return out, nil
}

// workflowEventTimerEffect gives stored events the timer that matches them against the open workflow waits on
// their keys, in the statement that stores them. stored names the CTE that returns their id, project_id and
// environment_id.
func workflowEventTimerEffect(stored string) string {
	return `,
workflow_event_timer AS (` + timerInsert(`SELECT 'workflow_event', s.id::text, s.project_id, s.environment_id, now() FROM `+stored+` s`) + `)`
}

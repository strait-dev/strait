package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// The replay of a dead letter of a workflow run (specs/workflowversion, rules 8 and P5-D9): a new run of the same
// workflow, from the start, with the same input, on the version that is current now, linked back by
// replay_of_run_id. The old run is never written. One replay is made of a dead letter: a request that comes
// again, because its answer was lost or because two people asked, gets the run the first one made.

// ErrWorkflowNotReplayable refuses the replay of a dead letter whose workflow cannot start a run now: it is
// disabled, archived, or has no current version.
var ErrWorkflowNotReplayable = errors.New("the workflow of the run cannot start a run")

// WorkflowReplaySource is what the replay of a dead letter copies into its new run.
type WorkflowReplaySource struct {
	RunID, ProjectID, EnvironmentID string
	WorkflowID                      string
	// VersionID is the current version of the workflow, which the new run is pinned to.
	VersionID      string
	Payload        json.RawMessage
	PayloadRef     *domain.ValueRef
	Priority       int
	ConcurrencyKey string
	Tags           json.RawMessage
	// CreatedBy is the actor the new run names, and Metadata what it is stored with. Neither is of the dead letter:
	// they say who asked for the replay. A trace of the request takes the place of the one in Metadata.
	CreatedBy string
	Metadata  map[string]string
}

// WorkflowReplayRequest is who asks for a replay. CreatedBy and Metadata go on the new run.
type WorkflowReplayRequest struct {
	CreatedBy string
	Metadata  map[string]string
}

// WorkflowReplay is the run that replays a dead letter.
type WorkflowReplay struct {
	RunID, WorkflowID string
	// Created is false when an earlier request made the run.
	Created bool
}

// WorkflowRunAdmit holds the limits of the project for a new run, first in the transaction that creates it: the
// admission lock of the project and the run quotas, as for a trigger. It refuses the run with the error of the limit.
type WorkflowRunAdmit func(ctx context.Context, tx DBTX, projectID string) error

// WorkflowRunCreator creates, in the transaction tx of the replay, the queued run of a workflow that source
// describes, with replay_of_run_id set to source.RunID, and returns its id. The trigger of workflow runs
// provides it, so a replay is admitted, limited and queued as any other run of the workflow.
type WorkflowRunCreator func(ctx context.Context, tx DBTX, source WorkflowReplaySource) (string, error)

// workflowReplayLockSQL locks the project and then the dead letter, as every replay of a dead letter does
// (lockDeadLetter), and reads what the replay copies, with the current version of its workflow.
func workflowReplayLockSQL() string {
	return `WITH ` + runProjectLock("$2::uuid") + `
SELECT r.id::text, r.project_id::text, COALESCE(r.environment_id::text, ''), w.id::text,
	CASE WHEN w.enabled AND w.archived_at IS NULL THEN COALESCE(w.current_version_id::text, '') ELSE '' END,
	r.payload, r.payload_ref::text, r.priority, COALESCE(r.concurrency_key, ''), r.tags
FROM runs r
JOIN workflows w ON w.id = r.definition_id AND w.project_id = r.project_id
WHERE r.id = $1::uuid AND r.project_id = $2::uuid AND r.kind = 'workflow' AND r.state = 'dead_letter'
  AND ($3::text = '' OR r.environment_id = NULLIF($3::text, '')::uuid)
  AND ` + runProjectLive + `
FOR UPDATE OF r`
}

// workflowReplayOfSQL finds the run that already replays a dead letter. It is a statement of its own after the
// lock, so it reads what a replay that held the lock before this one committed.
const workflowReplayOfSQL = `
SELECT id::text FROM runs WHERE replay_of_run_id = $1::uuid AND kind = 'workflow' ORDER BY id LIMIT 1`

// workflowReplayMadeSQL finds the run that already replays a dead letter of the project, before any lock: the link
// of a committed replay never changes, so a repeat of a request is answered without the limits a new run takes.
const workflowReplayMadeSQL = `
SELECT id::text, definition_id::text FROM runs
WHERE replay_of_run_id = $1::uuid AND project_id = $2::uuid AND kind = 'workflow'
  AND ($3::text = '' OR environment_id = NULLIF($3::text, '')::uuid)
ORDER BY id LIMIT 1`

// ReplayWorkflowDeadLetter makes the run that replays the dead letter runID of the scope, in its environment when
// the scope names one, with create, or returns
// the one an earlier request made. A run that is not a dead letter of a workflow in the scope is ErrRunNotFound
// or ErrRunConflict. admit, when set, holds the limits of the project first in the transaction, before the locks of
// the replay, as a trigger does (specs/admission, WorkflowAdmits); a repeat of a request that found its run takes
// no limit.
func (q *Queries) ReplayWorkflowDeadLetter(ctx context.Context, scope TenantScope, runID string, admit WorkflowRunAdmit, create WorkflowRunCreator) (WorkflowReplay, error) {
	return q.ReplayWorkflowDeadLetterFor(ctx, scope, runID, WorkflowReplayRequest{}, admit, create)
}

// ReplayWorkflowDeadLetterFor is ReplayWorkflowDeadLetter for a request that names its caller. A repeat of a request
// returns the run of the first one, which keeps the caller of the first.
func (q *Queries) ReplayWorkflowDeadLetterFor(
	ctx context.Context, scope TenantScope, runID string, by WorkflowReplayRequest, admit WorkflowRunAdmit, create WorkflowRunCreator,
) (WorkflowReplay, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReplayWorkflowDeadLetter")
	defer span.End()

	if create == nil {
		return WorkflowReplay{}, errors.New("replay workflow dead letter: no run creator")
	}
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return WorkflowReplay{}, fmt.Errorf("replay workflow dead letter: %w", err)
	}
	var replay WorkflowReplay
	err = q.WithTx(ctx, func(ctx context.Context, tx DBTX) error {
		replay = WorkflowReplay{}
		txQ := q.withDB(tx)
		if admit != nil {
			made, err := admitWorkflowReplay(ctx, tx, admit, runID, projectID, environmentID, &replay)
			if err != nil || made {
				return err
			}
		}
		made, err := txQ.makeWorkflowReplay(ctx, tx, scope, runID, by, create)
		replay = made
		return err
	})
	if err != nil {
		return WorkflowReplay{}, fmt.Errorf("replay workflow dead letter: %w", err)
	}
	return replay, nil
}

// makeWorkflowReplay locks the dead letter runID and returns the run that replays it: the one made before, or a new
// one from create.
func (q *Queries) makeWorkflowReplay(
	ctx context.Context, tx DBTX, scope TenantScope, runID string, by WorkflowReplayRequest, create WorkflowRunCreator,
) (WorkflowReplay, error) {
	source, err := q.lockWorkflowDeadLetter(ctx, scope, runID)
	if err != nil {
		return WorkflowReplay{}, err
	}
	var existing string
	err = tx.QueryRow(ctx, workflowReplayOfSQL, source.RunID).Scan(&existing)
	switch {
	case err == nil:
		return WorkflowReplay{RunID: existing, WorkflowID: source.WorkflowID}, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return WorkflowReplay{}, fmt.Errorf("look up the replay: %w", err)
	}
	if source.VersionID == "" {
		return WorkflowReplay{}, ErrWorkflowNotReplayable
	}
	source.CreatedBy, source.Metadata = by.CreatedBy, maps.Clone(by.Metadata)
	id, err := create(ctx, tx, source)
	if err != nil {
		return WorkflowReplay{}, err
	}
	return WorkflowReplay{RunID: id, WorkflowID: source.WorkflowID, Created: true}, nil
}

// admitWorkflowReplay finds the replay an earlier request made, unlocked, and reports it in replay; with none, it holds
// the limits of the project with admit before any lock of the replay is taken.
func admitWorkflowReplay(
	ctx context.Context, tx DBTX, admit WorkflowRunAdmit, runID, projectID, environmentID string, replay *WorkflowReplay,
) (made bool, err error) {
	err = tx.QueryRow(ctx, workflowReplayMadeSQL, runID, projectID, environmentID).Scan(&replay.RunID, &replay.WorkflowID)
	switch {
	case err == nil:
		return true, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return false, fmt.Errorf("look up the replay: %w", err)
	}
	return false, admit(ctx, tx, projectID)
}

func (q *Queries) lockWorkflowDeadLetter(ctx context.Context, scope TenantScope, runID string) (WorkflowReplaySource, error) {
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return WorkflowReplaySource{}, err
	}
	var (
		source   WorkflowReplaySource
		ref      *string
		priority int32
		payload  []byte
		tags     []byte
	)
	err = q.db.QueryRow(ctx, workflowReplayLockSQL(), runID, projectID, environmentID).Scan(&source.RunID, &source.ProjectID,
		&source.EnvironmentID, &source.WorkflowID, &source.VersionID, &payload, &ref, &priority,
		&source.ConcurrencyKey, &tags)
	if errors.Is(err, pgx.ErrNoRows) {
		return WorkflowReplaySource{}, q.whyNotWorkflowDeadLetter(ctx, scope, runID)
	}
	if err != nil {
		return WorkflowReplaySource{}, fmt.Errorf("lock the dead letter: %w", err)
	}
	if ref != nil {
		var value domain.ValueRef
		if err := json.Unmarshal([]byte(*ref), &value); err != nil {
			return WorkflowReplaySource{}, fmt.Errorf("lock the dead letter: payload reference: %w", err)
		}
		source.PayloadRef = &value
	}
	source.Payload, source.Tags, source.Priority = payload, tags, int(priority)
	return source, nil
}

// whyNotWorkflowDeadLetter says why a run could not be locked as a dead letter of a workflow of the scope. A
// run of another project, environment or kind is not found, so the answer does not tell them apart.
func (q *Queries) whyNotWorkflowDeadLetter(ctx context.Context, scope TenantScope, runID string) error {
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return err
	}
	var state string
	err = q.db.QueryRow(ctx, workflowRunStateSQL, runID, projectID, environmentID).Scan(&state)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return ErrRunNotFound
	case err != nil:
		return fmt.Errorf("load run state: %w", err)
	case domain.RunStateName(state) == domain.RunStateDeadLetter:
		// The state matched, so the lock was refused for the project, or its workflow is gone.
		return ErrRunNotFound
	}
	return fmt.Errorf("%w: run %s has state %s, expected dead_letter", ErrRunConflict, runID, state)
}

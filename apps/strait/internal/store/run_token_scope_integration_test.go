//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// runTokenCalls are the calls a run token reaches, made under scope against the run.
func runTokenCalls(q *store.Queries, run *domain.JobRun, scope store.ProjectScope) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"ensure active": func(ctx context.Context) error {
			return q.EnsureRunActiveForAttempt(ctx, scope, run.ID, 1)
		},
		"event": func(ctx context.Context) error {
			return q.InsertEventForActiveRun(ctx, scope, &domain.RunEvent{RunID: run.ID, Type: domain.EventLog, Level: "info", Message: "m"}, 1)
		},
		"annotate": func(ctx context.Context) error {
			return q.UpdateRunMetadataForActiveRun(ctx, scope, run.ID, map[string]string{"k": "stolen"}, 1)
		},
		"heartbeat": func(ctx context.Context) error {
			return q.UpdateHeartbeatForActiveRun(ctx, scope, run.ID, 1)
		},
		"checkpoint": func(ctx context.Context) error {
			return q.CreateRunCheckpointForActiveRun(ctx, scope, &domain.RunCheckpoint{RunID: run.ID, State: json.RawMessage(`{}`)}, 1)
		},
		"output": func(ctx context.Context) error {
			return q.UpsertRunOutputForActiveRun(ctx, scope, &domain.RunOutput{RunID: run.ID, OutputKey: "k", Value: json.RawMessage(`2`)}, 1)
		},
		"set state": func(ctx context.Context) error {
			return q.UpsertRunStateForActiveRun(ctx, scope, &domain.RunState{RunID: run.ID, StateKey: "k", Value: json.RawMessage(`2`)}, 1)
		},
		"read state": func(ctx context.Context) error {
			_, err := q.GetRunStateForActiveRun(ctx, scope, run.ID, "k", 1)
			return err
		},
		"list state": func(ctx context.Context) error {
			_, err := q.ListRunStateForActiveRun(ctx, scope, run.ID, 1)
			return err
		},
		"delete state": func(ctx context.Context) error {
			return q.DeleteRunStateForActiveRun(ctx, scope, run.ID, "k", 1)
		},
		"set memory": func(ctx context.Context) error {
			return q.UpsertJobMemoryWithQuotaForActiveRun(ctx, scope, run.ID,
				&domain.JobMemory{JobID: run.JobID, ProjectID: scope.ProjectID(), MemoryKey: "k", Value: json.RawMessage(`2`), SizeBytes: 1}, 1024, 4096, 1)
		},
		"read memory": func(ctx context.Context) error {
			_, err := q.GetJobMemoryForActiveRun(ctx, scope, run.ID, run.JobID, "k", 1)
			return err
		},
		"list memory": func(ctx context.Context) error {
			_, err := q.ListJobMemoryForActiveRun(ctx, scope, run.ID, run.JobID, 1)
			return err
		},
		"delete memory": func(ctx context.Context) error {
			return q.DeleteJobMemoryForActiveRun(ctx, scope, run.ID, run.JobID, "k", 1)
		},
		"resources": func(ctx context.Context) error {
			return q.CreateRunResourceSnapshotForActiveRun(ctx, scope, &domain.RunResourceSnapshot{RunID: run.ID}, 1)
		},
		"wait": func(ctx context.Context) error {
			return q.UpdateRunStatusScoped(ctx, scope, run.ID, domain.RunStateRunning, domain.RunStateWaiting, nil)
		},
		"complete": func(ctx context.Context) error {
			return q.UpdateRunStatusForActiveRunScoped(ctx, scope, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil, 1)
		},
	}
}

func TestRunTokenCallsHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	job := mustCreateJob(t, ctx, q, owner.ProjectID())
	run := mustCreateRun(t, ctx, q, job)
	require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
	require.NoError(t, q.UpsertRunStateForActiveRun(ctx, owner, &domain.RunState{RunID: run.ID, StateKey: "k", Value: json.RawMessage(`1`)}, 1))
	require.NoError(t, q.UpsertJobMemoryWithQuotaForActiveRun(ctx, owner, run.ID,
		&domain.JobMemory{JobID: job.ID, ProjectID: owner.ProjectID(), MemoryKey: "k", Value: json.RawMessage(`1`), SizeBytes: 1}, 1024, 4096, 1))

	// everything is every row a call above could touch.
	everything := func(t *testing.T) string {
		t.Helper()
		var rows string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT jsonb_build_object(
				'run', (SELECT to_jsonb(r) FROM runs r WHERE r.id = $1),
				'attempts', (SELECT jsonb_agg(to_jsonb(a)) FROM run_attempts a WHERE a.run_id = $1),
				'events', (SELECT jsonb_agg(to_jsonb(e) ORDER BY e.id) FROM run_events e WHERE e.run_id = $1),
				'checkpoints', (SELECT jsonb_agg(to_jsonb(c)) FROM run_checkpoints c WHERE c.run_id = $1),
				'outputs', (SELECT jsonb_agg(to_jsonb(o)) FROM run_outputs o WHERE o.run_id = $1),
				'state', (SELECT jsonb_agg(to_jsonb(s)) FROM run_state s WHERE s.run_id = $1),
				'resources', (SELECT jsonb_agg(to_jsonb(x)) FROM run_resource_snapshots x WHERE x.run_id = $1),
				'memory', (SELECT jsonb_agg(to_jsonb(m)) FROM job_memory m WHERE m.job_id = $2))::text`,
			run.ID, job.ID).Scan(&rows))
		return rows
	}

	for name, call := range runTokenCalls(q, run, other) {
		t.Run("DB-008 "+name+" under another project changes nothing", func(t *testing.T) {
			before := everything(t)
			require.ErrorIs(t, call(ctx), store.ErrRunNotFound)
			assert.Equal(t, before, everything(t))
		})
	}

	calls := runTokenCalls(q, run, owner)
	for _, name := range []string{
		"ensure active", "event", "annotate", "heartbeat", "checkpoint", "output", "set state", "read state",
		"list state", "delete state", "set memory", "read memory", "list memory", "delete memory", "resources",
		"complete",
	} {
		t.Run("DB-008 "+name+" under the run's own project succeeds", func(t *testing.T) {
			require.NoError(t, calls[name](ctx))
		})
	}

	t.Run("DB-008 another project cannot learn that a move already happened", func(t *testing.T) {
		err := q.UpdateRunStatusScoped(ctx, other, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil)
		require.ErrorIs(t, err, store.ErrRunNotFound)
	})
}

//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestScopedEventTriggerWritesHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(owner.ProjectID())})
	run := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: new(domain.RunStateWaiting)})
	waiting := mustCreateJobRunEventTrigger(t, ctx, q, owner.ProjectID(), run.ID, domain.EventTriggerStatusWaiting,
		"evt-"+newID(), time.Now().UTC(), nil, nil)

	rows := func(t *testing.T) string {
		t.Helper()
		var got string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT jsonb_build_object(
				'trigger', (SELECT to_jsonb(e) FROM event_triggers e WHERE e.id = $1),
				'run', (SELECT to_jsonb(r) FROM runs r WHERE r.id = $2))::text`, waiting.ID, run.ID).Scan(&got))
		return got
	}
	payload := json.RawMessage(`{"stolen":true}`)
	now := time.Now().UTC()

	for name, write := range map[string]func() error{
		"a status move": func() error {
			return q.UpdateEventTriggerStatusFromScoped(ctx, other, waiting.ID, domain.EventTriggerStatusWaiting,
				domain.EventTriggerStatusCanceled, nil, nil, "stolen")
		},
		"a sender record": func() error { return q.SetEventTriggerSentBy(ctx, other, waiting.ID, "stolen") },
		"a receive and requeue": func() error {
			return q.ReceiveEventAndRequeueRun(ctx, other, waiting.ID, payload, now, run.ID)
		},
		"a batch receive": func() error {
			_, err := q.BatchReceiveEventTriggers(ctx, other, []string{waiting.ID}, payload, now, "stolen")
			return err
		},
	} {
		t.Run("DB-008 "+name+" from another project changes nothing", func(t *testing.T) {
			before := rows(t)
			require.ErrorIs(t, write(), store.ErrEventTriggerNotFound)
			assert.Equal(t, before, rows(t))
		})
	}

	t.Run("DB-008 a pipeline cancel from another project takes no trigger", func(t *testing.T) {
		_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, owner.ProjectID(), domain.StepWaiting)
		mustCreatePipelineStepEventTrigger(t, ctx, q, owner.ProjectID(), wfRun.ID, stepRun.ID, domain.EventTriggerStatusWaiting,
			"evt-"+newID(), now, nil)

		status := func() (status string) {
			require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT status FROM event_triggers WHERE pipeline_step_run_id = $1`, stepRun.ID).Scan(&status))
			return status
		}

		_, err := q.CancelNonTerminalStepRunsScoped(ctx, other, wfRun.ID, now, "stolen")
		require.NoError(t, err)
		assert.Equal(t, domain.EventTriggerStatusWaiting, status())

		_, err = q.CancelNonTerminalStepRunsScoped(ctx, owner, wfRun.ID, now, "the run ended")
		require.NoError(t, err)
		assert.Equal(t, domain.EventTriggerStatusCanceled, status())
	})

	t.Run("DB-009 a purge from another project removes nothing", func(t *testing.T) {
		done := mustCreateJobRunEventTrigger(t, ctx, q, owner.ProjectID(), run.ID, domain.EventTriggerStatusCanceled,
			"evt-"+newID(), now.Add(-48*time.Hour), nil, nil)
		_, err := testDB.Pool.Exec(ctx, `UPDATE event_triggers SET expires_at = $2 WHERE id = $1`, done.ID, now.Add(-47*time.Hour))
		require.NoError(t, err)

		count, err := q.CountEventTriggersFinishedBeforeForProject(ctx, other, now)
		require.NoError(t, err)
		assert.Zero(t, count, "DB-007 the dry run counts none of them")
		deleted, err := q.DeleteEventTriggersFinishedBeforeForProject(ctx, other, now, 100)
		require.NoError(t, err)
		assert.Zero(t, deleted)

		deleted, err = q.DeleteEventTriggersFinishedBeforeForProject(ctx, owner, now, 100)
		require.NoError(t, err)
		assert.EqualValues(t, 1, deleted)
	})

	t.Run("DB-008 the trigger's own project receives it and requeues the run", func(t *testing.T) {
		require.NoError(t, q.ReceiveEventAndRequeueRun(ctx, owner, waiting.ID, json.RawMessage(`{"ok":true}`), now, run.ID))
		require.NoError(t, q.SetEventTriggerSentBy(ctx, owner, waiting.ID, "sender"))
		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, got.Status)
	})
}

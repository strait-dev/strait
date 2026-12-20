//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

type jobWebhook struct {
	URL, Type, Project string
	MaxAttempts        int
	Due, Unsigned      bool
	Payload            map[string]any
}

// jobWebhooks are the deliveries of the job's own webhook for the run, the oldest first.
func jobWebhooks(t *testing.T, ctx context.Context, runID string) []jobWebhook {
	t.Helper()
	rows, err := testDB.Pool.Query(ctx, `
		SELECT webhook_url, event_type, project_id::text, max_attempts,
		       status = 'pending' AND next_retry_at <= now(), webhook_secret IS NULL, payload
		FROM webhook_deliveries
		WHERE run_id = $1 AND subscription_id IS NULL AND payload_size_bytes = octet_length(payload::text)
		ORDER BY id`, runID)
	require.NoError(t, err)
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[jobWebhook])
	require.NoError(t, err)
	return out
}

// However a job run ends, the statement that ends it writes one delivery to the webhook of the job, and the same end
// met again writes none.
func TestEVT136_EveryEndOfAJobRunWritesItsWebhookOnce(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	q.SetWebhookMaxAttempts(7)
	project := newID()
	job := mustCreateJob(t, ctx, q, project)
	running := func(t *testing.T) *domain.JobRun {
		run := mustCreateRun(t, ctx, q, job)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		return run
	}
	now := time.Now().UTC()
	type end struct {
		name  string
		state domain.RunStateName
		do    func(t *testing.T, run *domain.JobRun) error
	}
	ends := []end{
		{"a batch of completions", domain.RunStateCompleted, func(t *testing.T, run *domain.JobRun) error {
			results, err := q.MoveRuns(ctx, []store.RunMove{completion(run, 0)})
			require.NoError(t, err)
			return results[0]
		}},
		{"a cancel of listed runs", domain.RunStateCanceled, func(_ *testing.T, run *domain.JobRun) error {
			_, err := q.BulkCancelRuns(ctx, []string{run.ID}, now, "stop")
			return err
		}},
		{"a cancel of the runs of the job", domain.RunStateCanceled, func(_ *testing.T, _ *domain.JobRun) error {
			_, err := q.CancelActiveRunsForJob(ctx, job.ID, "stop")
			return err
		}},
		{"the cancel of its parent", domain.RunStateCanceled, func(t *testing.T, run *domain.JobRun) error {
			parent := mustCreateRun(t, ctx, q, job)
			_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET parent_run_id = $2 WHERE id = $1`, run.ID, parent.ID)
			require.NoError(t, err)
			_, err = q.CancelDescendantsOfRuns(ctx, []string{parent.ID}, now, "stop")
			return err
		}},
	}
	for _, state := range domain.FinalRunStates() {
		ends = append(ends, end{"a move to " + string(state), state, func(_ *testing.T, run *domain.JobRun) error {
			fields := map[string]any{}
			if state == domain.RunStateFailed || state == domain.RunStateDeadLetter {
				fields["failure_reason"] = domain.FailureReasonJobError
			}
			fields["error"] = "why"
			return q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, state, fields)
		}})
	}
	for _, tc := range ends {
		t.Run(tc.name, func(t *testing.T) {
			run := running(t)
			if tc.state == domain.RunStateExpired {
				run = mustCreateRun(t, ctx, q, job)
				tc.do = func(_ *testing.T, run *domain.JobRun) error {
					return q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateExpired, map[string]any{"error": "why"})
				}
			}
			require.NoError(t, tc.do(t, run))
			got := jobWebhooks(t, ctx, run.ID)
			require.Len(t, got, 1)
			assert.Equal(t, job.WebhookURL, got[0].URL)
			assert.Equal(t, "run."+string(tc.state), got[0].Type)
			assert.Equal(t, project, got[0].Project)
			assert.Equal(t, 7, got[0].MaxAttempts)
			assert.True(t, got[0].Due)
			assert.True(t, got[0].Unsigned, "the project signs it and not the job")
			assert.Equal(t, run.ID, got[0].Payload["run_id"])
			assert.Equal(t, job.ID, got[0].Payload["job_id"])
			assert.Equal(t, project, got[0].Payload["project_id"])
			assert.Equal(t, string(tc.state), got[0].Payload["status"])
			_, err := time.Parse(time.RFC3339Nano, got[0].Payload["timestamp"].(string)) //nolint:forcetypeassert // A wrong type fails the test.
			require.NoError(t, err)

			_ = tc.do(t, run) //nolint:errcheck // A repeat may be refused; it must write nothing.
			assert.Len(t, jobWebhooks(t, ctx, run.ID), 1, "a repeat of the end")
		})
	}

	t.Run("the payload carries what the run ended with and leaves out what it has not", func(t *testing.T) {
		run := running(t)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"result": json.RawMessage(`{"ok":true}`)}))
		payload := jobWebhooks(t, ctx, run.ID)[0].Payload
		assert.Equal(t, map[string]any{"ok": true}, payload["result"])
		assert.NotContains(t, payload, "error")
		assert.NotContains(t, payload, "result_ref")
		assert.InDelta(t, 1, payload["attempt"], 0)
	})

	t.Run("an end that did not commit leaves none", func(t *testing.T) {
		run := running(t)
		died := errors.New("the process died")
		require.ErrorIs(t, q.RunInTx(ctx, func(ctx context.Context, tx *store.Queries) error {
			require.NoError(t, tx.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))
			return died
		}), died)
		assert.Empty(t, jobWebhooks(t, ctx, run.ID))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))
		assert.Len(t, jobWebhooks(t, ctx, run.ID), 1)
	})

	t.Run("a run that stays unfinished sends none", func(t *testing.T) {
		run := running(t)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateQueued, map[string]any{"attempt": 2}))
		assert.Empty(t, jobWebhooks(t, ctx, run.ID))
	})

	t.Run("a run of an earlier version goes to the address of that version", func(t *testing.T) {
		old := running(t)
		changed, err := q.GetJob(ctx, job.ID)
		require.NoError(t, err)
		changed.WebhookURL = "https://example.com/second"
		require.NoError(t, q.UpdateJob(ctx, scopedProject(project), changed))
		changed, err = q.GetJob(ctx, job.ID)
		require.NoError(t, err)
		recent := baseRun(changed, newID())
		recent.JobVersion = changed.Version
		require.NoError(t, q.CreateRun(ctx, recent))
		for _, id := range []string{old.ID, recent.ID} {
			_, err := q.BulkCancelRuns(ctx, []string{id}, now, "stop")
			require.NoError(t, err)
		}
		assert.Equal(t, job.WebhookURL, jobWebhooks(t, ctx, old.ID)[0].URL)
		assert.Equal(t, "https://example.com/second", jobWebhooks(t, ctx, recent.ID)[0].URL)
	})
}

// Only a job has a webhook of its own.
func TestEVT137_ARunWithNoJobWebhookWritesNone(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	silent := baseJob(newID(), newID())
	silent.WebhookURL = ""
	require.NoError(t, q.CreateJob(ctx, silent))
	run := mustCreateRun(t, ctx, q, silent)
	_, err := q.BulkCancelRuns(ctx, []string{run.ID}, time.Now().UTC(), "stop")
	require.NoError(t, err)
	assert.Empty(t, jobWebhooks(t, ctx, run.ID), "a job with no URL")

	f := newVersionFixture(t, domain.VersionGoneHold, "v1")
	workflow := f.start("v1")
	_, err = q.CancelWorkflowRun(ctx, f.scope, workflow.id, "stop", time.Now().UTC())
	require.NoError(t, err)
	assert.Empty(t, jobWebhooks(t, ctx, workflow.id), "a workflow run")

	plain := mustCreateRun(t, ctx, q, mustCreateJob(t, ctx, q, newID()))
	_, err = q.BulkCancelRuns(ctx, []string{plain.ID}, time.Now().UTC(), "stop")
	require.NoError(t, err)
	got := jobWebhooks(t, ctx, plain.ID)
	require.Len(t, got, 1)
	assert.Equal(t, 3, got[0].MaxAttempts, "a store that was told no number of attempts")
}

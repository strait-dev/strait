//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil/tracelog"
)

// runsWorkflow is specs/runs with a run of kind workflow and the guard workflowRules: the attempts of a stale
// workflow run are read from the run. Hidden covers the death of the call before its lease ages, and the read and the
// decision of the reaper before its write.
var runsWorkflow = tracelog.Model{Spec: "../../specs/runs/Runs.tla", Config: "../../specs/runs/RunsWorkflow.cfg", Hidden: 2}

// runsState reads the variables of specs/runs the test can see: the state, the attempt, the retry timer and the
// heartbeat of the open attempt.
func runsState(t *testing.T, ctx context.Context, runID string) tracelog.State {
	t.Helper()
	var (
		state, retry string
		attempt      int
		old          *bool
	)
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT r.state, r.attempt,
		       CASE WHEN r.next_retry_at IS NULL THEN 'none' WHEN r.next_retry_at > now() THEN 'waiting' ELSE 'due' END,
		       (SELECT a.heartbeat_at < now() - interval '1 hour' FROM run_attempts a
		        WHERE a.run_id = r.id AND a.outcome IS NULL ORDER BY a.attempt_number DESC LIMIT 1)
		FROM runs r WHERE r.id = $1`, runID).Scan(&state, &attempt, &retry, &old))
	out := tracelog.State{"st": state, "att": attempt, "retry": retry}
	if old != nil && state == string(domain.RunStateRunning) {
		out["hb"] = map[bool]string{true: "old", false: "fresh"}[*old]
	}
	return out
}

// A workflow run whose call stopped answering on its first attempt, with attempts left, is retried by its own
// policy: queued with the next attempt and a retry time, never dead-lettered "heartbeat lost" because the job
// reaper found no job for it (specs/runs, RunsFindingWorkflowRetry, DeadLetterOnlyWhenSpent; specs/workflowcall,
// rule 5).
func TestConform_StaleWorkflowRunRetries(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	var log tracelog.Log
	log.See(runsState(t, ctx, run.id))

	require.NoError(t, log.Do("Claim", func() (tracelog.State, error) {
		mustClaimLifecycleRun(t, ctx, &run)
		return runsState(t, ctx, run.id), nil
	}))
	require.NoError(t, log.Do("Age", func() (tracelog.State, error) {
		expireLifecycleLease(t, ctx, run)
		return runsState(t, ctx, run.id), nil
	}))

	// One pass of the reaper: the job runs, then the workflow calls.
	stale, err := q.ListStaleRuns(ctx, time.Minute)
	require.NoError(t, err)
	for i := range stale {
		require.NotEqual(t, run.id, stale[i].ID, "the job reaper, which reads attempts from a job, does not judge it")
	}
	require.NoError(t, log.Do("ReaperRequeue", func() (tracelog.State, error) {
		assert.Equal(t, 1, sweepLifecycleLeases(t, ctx, q))
		return runsState(t, ctx, run.id), nil
	}))
	attempt, due := lifecycleAttempt(t, ctx, run.id)
	assert.Equal(t, domain.RunStateQueued, lifecycleState(t, ctx, run.id), "not dead_letter on attempt 1 of 3")
	assert.Equal(t, 2, attempt)
	assert.NotNil(t, due)
	tracelog.Conform(t, &log, runsWorkflow)
}

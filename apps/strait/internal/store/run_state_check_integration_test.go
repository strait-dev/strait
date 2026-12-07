//go:build integration

package store_test

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var runCheckLiteral = regexp.MustCompile(`'([a-z_]+)'::text`)

// The schema lists the run states and failure reasons by hand, so each list must
// stay equal to the domain's.
func TestRunStateChecksMatchDomain(t *testing.T) {
	ctx := context.Background()

	states := make([]string, 0, len(domain.RunStates()))
	for _, state := range domain.RunStates() {
		states = append(states, string(state))
	}
	reasons := make([]string, 0, len(domain.FailureReasons()))
	for _, reason := range domain.FailureReasons() {
		reasons = append(reasons, string(reason))
	}

	checks := []struct {
		table      string
		constraint string
		want       []string
	}{
		{"job_runs", "job_runs_status_check", states},
		{"job_run_state", "job_run_state_status_check", states},
		{"job_run_terminal_state", "job_run_terminal_state_status_check", states},
		{"job_runs_history", "job_runs_history_status_check", states},
		{"job_run_lifecycle_events", "job_run_lifecycle_events_from_status_check", states},
		{"job_run_lifecycle_events", "job_run_lifecycle_events_to_status_check", states},
		{"queue_entries", "queue_entries_run_status_check", states},
		{"job_runs", "job_runs_failure_reason_check", reasons},
		{"job_run_state", "job_run_state_failure_reason_check", reasons},
		{"job_run_terminal_state", "job_run_terminal_state_failure_reason_check", reasons},
		{"job_runs_history", "job_runs_history_failure_reason_check", reasons},
	}
	for _, check := range checks {
		var definition string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT pg_get_constraintdef(oid)
			FROM pg_constraint
			WHERE conrelid = $1::text::regclass AND conname = $2`,
			check.table, check.constraint,
		).Scan(&definition), check.constraint)

		var got []string
		for _, match := range runCheckLiteral.FindAllStringSubmatch(definition, -1) {
			got = append(got, match[1])
		}
		assert.ElementsMatch(t, check.want, got, check.constraint)
	}
}

func TestRunStateChecksRejectBadRows(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-run-state-check"))
	run := baseRun(job, newID())
	require.NoError(t, q.CreateRun(ctx, run))

	rejects := func(t *testing.T, statement string) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, statement, run.ID)
		var pgErr *pgconn.PgError
		require.True(t, errors.As(err, &pgErr), "%s: error = %v", statement, err)
		assert.Equal(t, "23514", pgErr.Code, statement)
	}

	for _, retired := range []string{"delayed", "dequeued", "executing", "crashed", "system_failed", "replay_staged"} {
		t.Run("the retired state "+retired+" is rejected", func(t *testing.T) {
			rejects(t, "UPDATE job_run_state SET status = '"+retired+"' WHERE run_id = $1")
			rejects(t, "UPDATE job_runs SET status = '"+retired+"' WHERE id = $1")
		})
	}

	t.Run("failed and dead_letter require a failure reason", func(t *testing.T) {
		rejects(t, "UPDATE job_run_state SET status = 'failed' WHERE run_id = $1")
		rejects(t, "UPDATE job_run_state SET status = 'dead_letter' WHERE run_id = $1")
	})

	t.Run("a state that is not a failure carries no reason", func(t *testing.T) {
		rejects(t, "UPDATE job_run_state SET failure_reason = 'job_error' WHERE run_id = $1")
	})

	t.Run("code_changed belongs to dead_letter only", func(t *testing.T) {
		rejects(t, "UPDATE job_run_state SET status = 'failed', failure_reason = 'code_changed' WHERE run_id = $1")
	})

	t.Run("an unknown reason is rejected", func(t *testing.T) {
		rejects(t, "UPDATE job_run_state SET status = 'failed', failure_reason = 'transient' WHERE run_id = $1")
	})
}

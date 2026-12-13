//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// sweepShortestRetention sets the stack's project to keep finished runs for one
// day, the shortest the setting allows.
func sweepShortestRetention(ctx context.Context, s *Stack) error {
	_, err := s.DB.Exec(ctx,
		`INSERT INTO project_settings (project_id, retention_runs_days) VALUES ($1, 1)`, s.ProjectID())
	if err != nil {
		return fmt.Errorf("set retention: %w", err)
	}
	return nil
}

// sweepAgeRun moves a finished run and its ready-event rows ago into the past.
func sweepAgeRun(ctx context.Context, s *Stack, runID string, ago time.Duration) error {
	if _, err := s.DB.Exec(ctx, `
		UPDATE runs SET created_at = created_at - make_interval(secs => $2),
		       started_at = started_at - make_interval(secs => $2),
		       finished_at = finished_at - make_interval(secs => $2)
		WHERE id = $1`, runID, ago.Seconds()); err != nil {
		return fmt.Errorf("age run %s: %w", runID, err)
	}
	if _, err := s.DB.Exec(ctx,
		`UPDATE strait_pgque_ready_events SET emitted_at = emitted_at - make_interval(secs => $2) WHERE run_id = $1`,
		runID, ago.Seconds()); err != nil {
		return fmt.Errorf("age ready events of run %s: %w", runID, err)
	}
	return nil
}

// sweepForgetResponses drops the stored responses of the project, so the next
// repeat of a key is answered by the run that holds it. A stored response is one
// caller's: another caller with the same key meets only the run. want is the
// number of keyed requests made, so a response deleted early fails here.
func sweepForgetResponses(ctx context.Context, s *Stack, want int64) error {
	tag, err := s.DB.Exec(ctx, `DELETE FROM idempotency_keys WHERE project_id = $1`, s.ProjectID())
	if err != nil {
		return fmt.Errorf("forget stored responses: %w", err)
	}
	if n := tag.RowsAffected(); n != want {
		return fmt.Errorf("%d stored responses, want %d", n, want)
	}
	return nil
}

// sweepCountRows runs a query that returns one count.
func sweepCountRows(ctx context.Context, s *Stack, query string, args ...any) (int, error) {
	var n int
	if err := s.DB.QueryRow(ctx, query, args...).Scan(&n); err != nil {
		return 0, fmt.Errorf("count rows: %w", err)
	}
	return n, nil
}

// sweepWaitGone waits until the counting query returns zero, which is how a test
// knows a scheduler pass reached the rows.
func sweepWaitGone(ctx context.Context, s *Stack, query string, args ...any) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for {
		n, err := sweepCountRows(ctx, s, query, args...)
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		if err := sleepCtx(ctx, 100*time.Millisecond); err != nil {
			return fmt.Errorf("%d rows left: %w", n, err)
		}
	}
}

// sweepFinishedRun triggers a run with key and waits until it completes.
func sweepFinishedRun(ctx context.Context, s *Stack, jobID, key string) (string, error) {
	runID, err := s.TriggerRun(ctx, jobID, key)
	if err != nil {
		return "", err
	}
	status, err := s.WaitRunStatus(ctx, runID, isTerminal)
	if err != nil {
		return "", err
	}
	if status != domain.RunStateCompleted {
		return "", fmt.Errorf("run %s ended %s", runID, status)
	}
	return runID, nil
}

// TestPostgresKeyOutlivesRetention restarts every scheduler, so run retention
// makes a pass, with one finished run inside its idempotency key window and one
// past it, in a project with the shortest retention.
func TestPostgresKeyOutlivesRetention(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "kept-for-its-key"})
	require.NoError(t, err)

	inside, err := sweepFinishedRun(ctx, s, jobID, "dur-077-inside")
	require.NoError(t, err)
	past, err := sweepFinishedRun(ctx, s, jobID, "dur-077-past")
	require.NoError(t, err)
	require.NoError(t, sweepShortestRetention(ctx, s))
	require.NoError(t, sweepAgeRun(ctx, s, inside, 23*time.Hour))
	require.NoError(t, sweepAgeRun(ctx, s, past, 25*time.Hour))

	require.NoError(t, KillAll(ctx, []*Process{s.Process("worker-1"), s.Process("worker-2")}))
	require.NoError(t, sweepWaitGone(ctx, s, `SELECT count(*) FROM runs WHERE id = $1`, past))

	t.Run("DUR-077 retention keeps a run until its key window ends, so the key starts nothing new", func(t *testing.T) {
		require.NoError(t, sweepForgetResponses(ctx, s, 2))
		res, err := s.TriggerOnce(ctx, jobID, "dur-077-inside")
		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, res.Status)
		assert.Equal(t, inside, res.RunID, "the key answered with another run")

		runs, err := s.JobRuns(ctx, jobID)
		require.NoError(t, err)
		require.Len(t, runs, 1, "only the run inside its window is left: %+v", runs)
		assert.Equal(t, inside, runs[0].ID)
		assert.Equal(t, 1, s.Endpoint.Effects()[inside])
	})
}

// TestPostgresStartKeyAcrossDeploy restarts every process between a start and
// its repeat, as a deploy does.
func TestPostgresStartKeyAcrossDeploy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "started-before-the-deploy"})
	require.NoError(t, err)

	const key = "dur-078"
	runID, err := sweepFinishedRun(ctx, s, jobID, key)
	require.NoError(t, err)
	require.NoError(t, KillAll(ctx, s.Processes()))

	// The formulas of the keys the engine builds itself are pinned beside
	// them, in internal/scheduler and internal/crypto.
	t.Run("DUR-078 a start key is stored as sent, so a repeat after a deploy finds the old run", func(t *testing.T) {
		n, err := sweepCountRows(ctx, s,
			`SELECT count(*) FROM runs WHERE definition_id = $1 AND idempotency_key = $2`, jobID, key)
		require.NoError(t, err)
		assert.Equal(t, 1, n, "the run does not hold the key as the client sent it")

		res, err := s.TriggerOnce(ctx, jobID, key)
		require.NoError(t, err)
		assert.Equal(t, runID, res.RunID)
		runs, err := s.JobRuns(ctx, jobID)
		require.NoError(t, err)
		assert.Len(t, runs, 1, "the repeat made another run: %+v", runs)
		assert.Equal(t, 1, s.Endpoint.Effects()[runID])
	})
}

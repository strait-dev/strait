//go:build crash

package crash

import (
	"context"
	"errors"
	"fmt"
	"time"

	"strait/internal/domain"
)

// JobRuns reads every run row of one job, like Runs does for the project.
func (s *Stack) JobRuns(ctx context.Context, jobID string) ([]RunState, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT r.id, rs.status, rs.attempt, COALESCE(r.payload->>'key', r.idempotency_key, '')
		FROM job_runs r
		JOIN job_run_read_state rs ON rs.run_id = r.id
		WHERE r.project_id = $1 AND r.job_id = $2
		ORDER BY r.created_at, r.id`, s.projectID, jobID)
	if err != nil {
		return nil, fmt.Errorf("read runs of job %s: %w", jobID, err)
	}
	defer rows.Close()
	var out []RunState
	for rows.Next() {
		var st RunState
		var status string
		if err := rows.Scan(&st.ID, &status, &st.Attempt, &st.TriggerKey); err != nil {
			return nil, fmt.Errorf("scan run: %w", err)
		}
		st.Status = domain.RunStateName(status)
		out = append(out, st)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read runs of job %s: %w", jobID, err)
	}
	return out, nil
}

// ErrRunNotFinished means a run did not reach a terminal state in time.
var ErrRunNotFinished = errors.New("run did not finish")

// WaitRunStatus polls one run until its state satisfies done, and returns
// the last state it read.
func (s *Stack) WaitRunStatus(ctx context.Context, runID string, done func(domain.RunStateName) bool) (domain.RunStateName, error) {
	var last domain.RunStateName
	for {
		var status string
		err := s.DB.QueryRow(ctx, `SELECT status FROM job_run_read_state WHERE run_id = $1`, runID).Scan(&status)
		if err == nil {
			last = domain.RunStateName(status)
			if done(last) {
				return last, nil
			}
		}
		if err := sleepCtx(ctx, 100*time.Millisecond); err != nil {
			return last, fmt.Errorf("run %s is %q: %w: %w", runID, last, ErrRunNotFinished, err)
		}
	}
}

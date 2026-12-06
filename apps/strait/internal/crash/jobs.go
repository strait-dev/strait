//go:build crash

package crash

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"time"

	"strait/internal/domain"
)

// JobOptions changes what CreateJobWith sends beyond a JobSpec.
type JobOptions struct {
	// EndpointURL is where the job dispatches. The default is the stack's
	// endpoint; a Gate's URL puts the gate in front of it.
	EndpointURL string
	// Fields are added to the create-job request over the defaults, for
	// settings CreateJob does not set, such as "cron",
	// "cron_overlap_policy", or "max_concurrency".
	Fields map[string]any
}

// CreateJobWith creates an HTTP job like CreateJob, with the endpoint and
// extra fields from opts.
func (s *Stack) CreateJobWith(ctx context.Context, spec JobSpec, opts JobOptions) (string, error) {
	if spec.MaxAttempts == 0 {
		spec.MaxAttempts = 10
	}
	if spec.TimeoutSecs == 0 {
		spec.TimeoutSecs = 30
	}
	endpoint := opts.EndpointURL
	if endpoint == "" {
		endpoint = s.Endpoint.URL()
	}
	body := map[string]any{
		"project_id":        s.projectID,
		"name":              spec.Name,
		"slug":              spec.Name,
		"endpoint_url":      endpoint,
		"max_attempts":      spec.MaxAttempts,
		"timeout_secs":      spec.TimeoutSecs,
		"retry_strategy":    "fixed",
		"retry_delays_secs": []int{1},
	}
	maps.Copy(body, opts.Fields)
	var out struct {
		ID string `json:"id"`
	}
	status, err := s.post(ctx, "/v1/jobs/", "", body, &out)
	if err != nil {
		return "", fmt.Errorf("create job %s: %w", spec.Name, err)
	}
	if status != http.StatusCreated || out.ID == "" {
		return "", fmt.Errorf("create job %s: status %d", spec.Name, status)
	}
	return out.ID, nil
}

// TriggerResult is the answer to one trigger request.
type TriggerResult struct {
	// Status is the HTTP status, or 0 when no answer arrived.
	Status int
	// RunID is the run the answer named, empty on an error status.
	RunID string
}

// TriggerOnce sends one trigger request with an idempotency key and returns
// the answer without retrying, so a test can see each status the API gives
// for a key. An error status is a result, not an error; the error is for a
// request that got no answer.
func (s *Stack) TriggerOnce(ctx context.Context, jobID, key string) (TriggerResult, error) {
	var out struct {
		ID string `json:"id"`
	}
	status, err := s.post(ctx, "/v1/jobs/"+jobID+"/trigger", key, map[string]any{"payload": map[string]any{"key": key}}, &out)
	if status != 0 {
		return TriggerResult{Status: status, RunID: out.ID}, nil
	}
	return TriggerResult{}, err
}

// ReplayDeadLetter moves a dead_letter run back to queued through the API.
func (s *Stack) ReplayDeadLetter(ctx context.Context, runID string) error {
	status, err := s.post(ctx, "/v1/runs/"+runID+"/dlq-replay", "", map[string]any{}, nil)
	if err != nil {
		return fmt.Errorf("replay dead letter run %s: %w", runID, err)
	}
	if status != http.StatusOK {
		return fmt.Errorf("replay dead letter run %s: status %d", runID, status)
	}
	return nil
}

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
		st.Status = domain.RunStatus(status)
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
func (s *Stack) WaitRunStatus(ctx context.Context, runID string, done func(domain.RunStatus) bool) (domain.RunStatus, error) {
	var last domain.RunStatus
	for {
		var status string
		err := s.DB.QueryRow(ctx, `SELECT status FROM job_run_read_state WHERE run_id = $1`, runID).Scan(&status)
		if err == nil {
			last = domain.RunStatus(status)
			if done(last) {
				return last, nil
			}
		}
		select {
		case <-ctx.Done():
			return last, fmt.Errorf("run %s is %q: %w: %w", runID, last, ErrRunNotFinished, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

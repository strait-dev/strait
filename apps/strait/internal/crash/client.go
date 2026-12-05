//go:build crash

package crash

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// JobSpec describes a job the harness creates. Every job dispatches to the
// stack's fake endpoint.
type JobSpec struct {
	Name string
	// MaxAttempts bounds attempts per run, including attempts lost to kills.
	// The default is 10.
	MaxAttempts int
	// TimeoutSecs bounds one call to the endpoint. The default is 30.
	TimeoutSecs int
}

// ErrNoAPI means no process that serves the API is running.
var ErrNoAPI = errors.New("no running api process")

// CreateJob creates an HTTP job in the stack's project and returns its ID.
// Failed attempts retry with a fixed 1 s delay so the retry path stays fast.
func (s *Stack) CreateJob(ctx context.Context, spec JobSpec) (string, error) {
	if spec.MaxAttempts == 0 {
		spec.MaxAttempts = 10
	}
	if spec.TimeoutSecs == 0 {
		spec.TimeoutSecs = 30
	}
	body := map[string]any{
		"project_id":        s.projectID,
		"name":              spec.Name,
		"slug":              spec.Name,
		"endpoint_url":      s.Endpoint.URL(),
		"max_attempts":      spec.MaxAttempts,
		"timeout_secs":      spec.TimeoutSecs,
		"retry_strategy":    "fixed",
		"retry_delays_secs": []int{1},
	}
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

// TriggerRun triggers one run of a job with an idempotency key and returns
// the run ID. It retries across API restarts with the same key until ctx
// ends, so a trigger whose response was lost to a kill does not create a
// second run.
func (s *Stack) TriggerRun(ctx context.Context, jobID, key string) (string, error) {
	backoff := 50 * time.Millisecond
	for {
		var out struct {
			ID string `json:"id"`
		}
		status, err := s.post(ctx, "/v1/jobs/"+jobID+"/trigger", key, map[string]any{"payload": map[string]any{"key": key}}, &out)
		if err == nil && (status == http.StatusCreated || status == http.StatusOK) && out.ID != "" {
			return out.ID, nil
		}
		if err == nil {
			err = fmt.Errorf("status %d", status)
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("trigger job %s with key %s: %w (last error: %w)", jobID, key, ctx.Err(), err)
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, time.Second)
	}
}

func (s *Stack) apiProcess() *Process {
	for _, p := range s.procs {
		if p.ServesAPI() && p.Running() {
			return p
		}
	}
	return nil
}

func (s *Stack) post(ctx context.Context, path, idempotencyKey string, body, out any) (int, error) {
	p := s.apiProcess()
	if p == nil {
		return 0, ErrNoAPI
	}
	data, err := json.Marshal(body)
	if err != nil {
		return 0, fmt.Errorf("encode request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.BaseURL()+path, bytes.NewReader(data))
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Internal-Secret", s.internalSecret)
	req.Header.Set("X-Project-Id", s.projectID)
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return 0, fmt.Errorf("post %s: %w", path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("post %s: status %d: %s", path, resp.StatusCode, bytes.TrimSpace(raw))
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode response: %w", err)
		}
	}
	return resp.StatusCode, nil
}

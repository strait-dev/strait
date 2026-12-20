package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"strait/internal/domain"
	"strait/internal/publicid"
)

// client talks to one Strait server with the internal secret, as every
// scenario's setup and its API clients do.
type client struct {
	// apis are the URLs of the server's API processes, which take the requests in turn.
	apis []string
	next atomic.Uint64
	http *http.Client

	// spread gives each request its own forwarded client address. The job
	// create and batch routes carry fixed per-address limits of 30 and 10 a
	// minute that a setup of thousands of jobs would meet, and the server
	// trusts the harness's loopback address as a proxy. A scenario turns it
	// off before its measured load so that load keeps one address.
	spread atomic.Bool
	seq    atomic.Uint64
}

// nextAPI returns the API processes in turn.
func (c *client) nextAPI() string {
	return c.apis[(c.next.Add(1)-1)%uint64(len(c.apis))]
}

func newClient(apis []string, conns int) *client {
	c := &client{
		apis: apis,
		http: &http.Client{
			Timeout: 60 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        conns,
				MaxIdleConnsPerHost: conns,
				MaxConnsPerHost:     0,
			},
		},
	}
	c.spread.Store(true)
	return c
}

// spreadAddresses turns the per-request forwarded address on or off.
func (c *client) spreadAddresses(on bool) { c.spread.Store(on) }

// statusError is the error of an answer with a status of 300 or more. A client
// that is told to retry later reads RetryAfter from it.
type statusError struct {
	Method     string
	Path       string
	Status     int
	RetryAfter time.Duration
	Body       string
}

func (e *statusError) Error() string {
	return fmt.Sprintf("%s %s: status %d: %s", e.Method, e.Path, e.Status, e.Body)
}

// do sends one request and decodes a JSON answer into out when it is not nil.
// It returns the status code, which is set even when the error is not nil.
func (c *client) do(ctx context.Context, method, path, project string, body, out any) (int, error) {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return 0, fmt.Errorf("marshal %s %s: %w", method, path, err)
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.nextAPI()+path, reader)
	if err != nil {
		return 0, fmt.Errorf("build %s %s: %w", method, path, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Internal-Secret", internalSecret)
	if project != "" {
		req.Header.Set("X-Project-Id", project)
	}
	if c.spread.Load() {
		n := c.seq.Add(1)
		req.Header.Set("X-Forwarded-For", fmt.Sprintf("10.%d.%d.%d", n>>16&0xff, n>>8&0xff, n&0xff))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, fmt.Errorf("read %s %s: %w", method, path, err)
	}
	if resp.StatusCode >= http.StatusMultipleChoices {
		retry := 0
		if secs, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && secs > 0 {
			retry = secs
		}
		return resp.StatusCode, &statusError{
			Method: method, Path: path, Status: resp.StatusCode,
			RetryAfter: time.Duration(retry) * time.Second, Body: truncate(raw, 300),
		}
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode %s %s: %w", method, path, err)
		}
	}
	return resp.StatusCode, nil
}

// doSetup is do for a call that builds the scene, not one a step measures: a
// server that answers 429 while it settles is waited out.
func (c *client) doSetup(ctx context.Context, method, path, project string, body, out any) (int, error) {
	var status int
	err := retryRefused(ctx, func() error {
		var err error
		status, err = c.do(ctx, method, path, project, body, out)
		return err
	})
	return status, err
}

func truncate(raw []byte, n int) string {
	if len(raw) <= n {
		return string(raw)
	}
	return string(raw[:n]) + "..."
}

// jobSpec is the part of a job a scenario chooses.
type jobSpec struct {
	Project        string
	Name           string
	EndpointURL    string
	MaxConcurrency int
	// Cron is the schedule that scheduledJobs makes for the job.
	Cron        string
	TimeoutSecs int
	// ExecutionMode is "worker" for a job that streams to a gRPC worker, and
	// Queue is the queue that worker serves.
	ExecutionMode string
	Queue         string
}

func (j jobSpec) body() map[string]any {
	timeout := j.TimeoutSecs
	if timeout == 0 {
		timeout = 60
	}
	body := map[string]any{
		"project_id":    j.Project,
		"name":          j.Name,
		"slug":          j.Name,
		"endpoint_url":  j.EndpointURL,
		"dispatch_mode": "http",
		"max_attempts":  1,
		"timeout_secs":  timeout,
	}
	if j.ExecutionMode == "worker" {
		body["dispatch_mode"] = "worker"
		body["queue_name"] = j.Queue
		delete(body, "endpoint_url")
	}
	if j.MaxConcurrency > 0 {
		body["max_concurrency"] = j.MaxConcurrency
	}
	return body
}

type idResponse struct {
	ID string `json:"id"`
}

// retryRefused runs fn again, after the wait the server asked for, while the
// server answers 429. A setup call made while the server sheds load is delayed,
// not failed.
func retryRefused(ctx context.Context, fn func() error) error {
	var err error
	for range setupAttempts {
		err = fn()
		var refused *statusError
		if !errors.As(err, &refused) || refused.Status != http.StatusTooManyRequests {
			return err
		}
		select {
		case <-time.After(clampBackoff(refused.RetryAfter)):
		case <-ctx.Done():
			return fmt.Errorf("retry a refused call: %w", ctx.Err())
		}
	}
	return err
}

// setupAttempts is how many times a refused setup call is tried.
const setupAttempts = 30

func (c *client) createJob(ctx context.Context, spec jobSpec) (string, error) {
	var job idResponse
	err := retryRefused(ctx, func() error {
		_, err := c.do(ctx, http.MethodPost, "/v2/jobs", spec.Project, spec.body(), &job)
		return err
	})
	if err != nil {
		return "", err
	}
	if job.ID == "" {
		return "", fmt.Errorf("create job %s: no id in the answer", spec.Name)
	}
	return job.ID, nil
}

// runPath is the route of a run, whose id the harness holds as the database does.
func runPath(runID string) string { return "/v2/runs/" + publicid.Encode(domain.IDPrefixRun, runID) }

// triggerJob triggers one run and returns its id, as the database holds it, and the status code.
func (c *client) triggerJob(ctx context.Context, project, jobID string) (runID string, httpStatus int, err error) {
	var run idResponse
	status, err := c.do(ctx, http.MethodPost, "/v2/jobs/"+jobID+"/trigger", project,
		map[string]any{"payload": map[string]any{"bench": true}}, &run)
	return publicid.UUID(run.ID), status, err
}

// pipelineStep is one step of a pipeline a scenario builds.
type pipelineStep struct {
	Ref       string   `json:"step_ref"`
	JobID     string   `json:"job_id,omitempty"`
	DependsOn []string `json:"depends_on,omitempty"`
	Payload   any      `json:"payload,omitempty"`
	// StepType, EventKey and EventTimeoutSecs describe a wait_for_event step.
	StepType         string `json:"step_type,omitempty"`
	EventKey         string `json:"event_key,omitempty"`
	EventTimeoutSecs int    `json:"event_timeout_secs,omitempty"`
}

func (c *client) createPipeline(ctx context.Context, project, name string, parallel int, steps []pipelineStep) (string, error) {
	body := map[string]any{
		"project_id": project,
		"name":       name,
		"slug":       name,
		"enabled":    true,
		"steps":      steps,
	}
	if parallel > 0 {
		body["max_parallel_steps"] = parallel
	}
	var wf idResponse
	if _, err := c.doSetup(ctx, http.MethodPost, "/v2/pipelines", project, body, &wf); err != nil {
		return "", err
	}
	if wf.ID == "" {
		return "", fmt.Errorf("create pipeline %s: no id in the answer", name)
	}
	return wf.ID, nil
}

func (c *client) triggerPipeline(ctx context.Context, project, pipelineID string, payload any) (string, error) {
	var run idResponse
	if _, err := c.do(ctx, http.MethodPost, "/v2/pipelines/"+pipelineID+"/trigger", project,
		map[string]any{"payload": payload}, &run); err != nil {
		return "", err
	}
	return run.ID, nil
}

// createAPIKey creates a project key that carries every scope and returns its secret.
func (c *client) createAPIKey(ctx context.Context, project, name string) (string, error) {
	var key struct {
		Key string `json:"key"`
	}
	if _, err := c.doSetup(ctx, http.MethodPost, "/v2/api-keys/", project, map[string]any{
		"project_id": project, "name": name, "scopes": []string{"*"}, "expires_in_days": 1,
	}, &key); err != nil {
		return "", err
	}
	if key.Key == "" {
		return "", fmt.Errorf("create api key %s: no key in the answer", name)
	}
	return key.Key, nil
}
